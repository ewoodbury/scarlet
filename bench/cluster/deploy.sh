#!/bin/sh
# Copy this directory to the live paths on sjc-gpu-01 and restart the drainer.
# Each file is replaced by rename, because a running shell reads its script as
# it goes. A Job that is running keeps the scripts it started with.
#   deploy.sh          install
#   deploy.sh --files  install, leave the running drainer alone
#   deploy.sh --check  only compare, exit 1 on a difference
set -eu
cd "$(dirname "$0")"
HOST="${BENCH_SSH:-ethanw@sjc-gpu-01}"
STATE=/data/opencode-state/home/.local
BIN=/home/ethanw/scarlet-bench/bin
UNIT=/home/ethanw/.config/systemd/user

# <file here> <live path>
MAP="
run.sh $STATE/share/scarlet-bench/run.sh
score.awk $STATE/share/scarlet-bench/score.awk
interference.sh $STATE/share/scarlet-bench/interference.sh
known-mismatch.txt $STATE/share/scarlet-bench/known-mismatch.txt
job.yaml $STATE/share/scarlet-bench/job.yaml
submit-incluster.sh $STATE/bin/bench-submit
enqueue.sh $STATE/bin/bench-enqueue
enqueue.sh $BIN/enqueue.sh
queue.sh $BIN/queue.sh
hostwatch.pl $BIN/hostwatch.pl
scarlet-bench-queue.service $UNIT/scarlet-bench-queue.service
apply-host.sh /home/ethanw/scarlet-bench/apply-host.sh
scarlet-bench-cpus.nix /home/ethanw/scarlet-bench/scarlet-bench-cpus.nix
scarlet-bench-cpus.sh /home/ethanw/scarlet-bench/scarlet-bench-cpus.sh
job-memory.yaml $STATE/share/scarlet-bench/job-memory.yaml
memory-run.sh $STATE/share/scarlet-bench/memory-run.sh
memory-bytes.sh $STATE/share/scarlet-bench/memory-bytes.sh
memory-classify.sh $STATE/share/scarlet-bench/memory-classify.sh
memory-sample.sh $STATE/share/scarlet-bench/memory-sample.sh
memory-compare.py $STATE/share/scarlet-bench/memory-compare.py
memory-render.sh $STATE/share/scarlet-bench/memory-render.sh
memory-close.sh $STATE/share/scarlet-bench/memory-close.sh
memory-enqueue.sh $BIN/memory-enqueue.sh
memory-close.sh $BIN/memory-close.sh
memory-warm-cache.sh $BIN/memory-warm-cache.sh
memory-data.sh $BIN/memory-data.sh
memory-fetch-tools.sh $BIN/memory-fetch-tools.sh
SparkQuery.java $STATE/share/scarlet-bench/SparkQuery.java
"

if [ "${1:-}" = --check ]; then
  live=$(echo "$MAP" | awk 'NF { print $2 }' | ssh -o BatchMode=yes "$HOST" 'xargs sha256sum 2>/dev/null' || true)
  echo "$MAP" | while read -r from to; do
    [ -n "$from" ] || continue
    want=$(shasum -a 256 "$from" | cut -d' ' -f1)
    if echo "$live" | grep -q "^$want  $to\$"; then echo "same    $to"; else echo "DIFFERS $to"; fi
  done | sort | awk '{ print } /^DIFFERS/ { bad = 1 } END { exit bad }'
  exit $?
fi

sh ./test-score.sh > /dev/null
sh ./test-run.sh > /dev/null
sh ./test-cpus.sh > /dev/null
sh ./test-memory.sh > /dev/null
echo "$MAP" | while read -r from to; do
  [ -n "$from" ] || continue
  mode=755
  case $from in *.yaml|*.txt|*.awk|*.service|*.nix|*.java) mode=644 ;; esac
  ssh -o BatchMode=yes "$HOST" "mkdir -p '$(dirname "$to")' && cat > '$to.new' && chmod $mode '$to.new' && mv '$to.new' '$to'" < "$from" || exit 1
done
if [ "${1:-}" != --files ]; then
  ssh -o BatchMode=yes "$HOST" 'systemctl --user daemon-reload && systemctl --user enable scarlet-bench-queue && systemctl --user restart scarlet-bench-queue && sleep 1 && systemctl --user is-active scarlet-bench-queue'
fi
exec sh ./deploy.sh --check
