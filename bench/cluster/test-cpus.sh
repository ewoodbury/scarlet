#!/bin/sh
# Drive scarlet-bench-cpus.sh with a fake cgroup tree and a fake systemctl.
set -eu
HERE=$(CDPATH= cd -- "$(dirname "$0")" && pwd)
T=$(mktemp -d)
trap 'kill "$pid" 2>/dev/null || true; rm -rf "$T"' EXIT
pid=
mkdir -p "$T/bin" "$T/cg/kubepods.slice/kubepods-burstable.slice" "$T/cg/system.slice" "$T/cg/user.slice"
for n in 8 9 10 11 12 13 14 15 24 25 26 27 28 29 30 31; do mkdir -p "$T/cpu/cpu$n/cpufreq"; done
printf '#!/bin/sh\n[ -f "%s/fail" ] && exit 1\necho "$3 $4" >> "%s/calls"\n' "$T" "$T" > "$T/bin/systemctl"
chmod +x "$T/bin/systemctl"
is() {
  n=0
  until [ "$(tail -n 1 "$T/calls" 2>/dev/null)" = "user.slice AllowedCPUs=$1" ] &&
        [ "$(cat "$T/cpu/cpu31/cpufreq/scaling_governor")" = "$2" ]; do
    n=$((n + 1))
    [ "$n" -lt 60 ] || { echo "FAIL $3" >&2; cat "$T/calls" >&2; exit 1; }
    sleep 0.2
  done
  echo "$3"
}
PATH="$T/bin:$PATH" CG="$T/cg" CPU="$T/cpu" sh -e "$HERE/scarlet-bench-cpus.sh" > "$T/log" 2>&1 &
pid=$!
is 0-31 powersave "free at start"
mkdir "$T/cg/kubepods.slice/kubepods-podabc.slice"
is 0-7,16-23 performance "reserved when a benchmark pod appears"
: > "$T/fail"
rmdir "$T/cg/kubepods.slice/kubepods-podabc.slice"
sleep 3
rm "$T/fail"
is 0-31 powersave "released when it is gone, after a failed first try"
mkdir "$T/cg/kubepods.slice/kubepods-podabc.slice"
is 0-7,16-23 performance "reserved again"
kill "$pid"
is 0-31 powersave "released when the service stops"
echo "all CPU reservation checks passed"
