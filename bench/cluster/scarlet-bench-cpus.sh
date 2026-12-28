# Reserve CPUs 8-15 and 24-31 while a benchmark pod exists, release them after.
# Runs as root from scarlet-bench-cpus.nix.
#
# Kubelet puts a Guaranteed pod directly under kubepods.slice and every other
# pod under kubepods-burstable.slice or kubepods-besteffort.slice. The
# benchmark is the only Guaranteed pod on this machine, so its cgroup is the
# signal, and limiting the other slices leaves CCD1 to it. These are live
# cgroup settings: nothing restarts, and running threads move at once.
# NixOS starts service scripts with set -e. A failed change is retried here.
set +e -u
CG=${CG:-/sys/fs/cgroup}
CPU=${CPU:-/sys/devices/system/cpu}
state=unknown

# set_cpus <cpu list> <governor>. Returns 1 if any part failed.
set_cpus() {
  bad=0
  for slice in kubepods-burstable.slice kubepods-besteffort.slice \
               kubernetes.slice system.slice user.slice; do
    [ -d "$CG/$slice" ] || [ -d "$CG/kubepods.slice/$slice" ] || continue
    systemctl set-property --runtime "$slice" "AllowedCPUs=$1" || bad=1
  done
  for n in 8 9 10 11 12 13 14 15 24 25 26 27 28 29 30 31; do
    echo "$2" > "$CPU/cpu$n/cpufreq/scaling_governor" || bad=1
  done
  return "$bad"
}

release() { set_cpus 0-31 powersave && state=free && echo "released CPUs 8-15,24-31"; }
reserve() { set_cpus 0-7,16-23 performance && state=reserved && echo "reserved CPUs 8-15,24-31"; }

trap 'release; exit 0' TERM INT
release
while :; do
  want=free
  for pod in "$CG"/kubepods.slice/kubepods-pod*.slice; do
    [ -d "$pod" ] && want=reserved
  done
  # A failed change leaves the state as it was, so the next turn retries it.
  if [ "$want" != "$state" ]; then
    if [ "$want" = reserved ]; then reserve; else release; fi
  fi
  sleep 2 &
  wait $!
done
