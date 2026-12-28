# The host side

The benchmark needs CPUs 8-15 to itself, with the SMT siblings 24-31 idle, and
a steady clock. `scarlet-bench-cpus.nix` does that. The harness works without
it, and then most timed runs end in exit 2 while the workers are building.

## The machine

`sjc-gpu-01` is a Ryzen 9 5900XT, 16 cores and 32 threads.

| CCD | Logical CPUs | SMT siblings | Who runs there |
| --- | --- | --- | --- |
| CCD0 | 0-7 | 16-23 | everything else |
| CCD1 | 8-15 | 24-31 | the benchmark, siblings idle |

## Who was on the benchmark CPUs

Measured from the host on 2026-12-27 with `hostwatch.pl` during a benchmark:

| Container | Cores on 8-15 | Cores on 24-31 |
| --- | ---: | ---: |
| `dev/opencode` (sbt and scalac of the workers) | 0.46 | 1.72 |
| `inference/muse-glimmer` (xe-serve) | 0.04 | 0.22 |
| containerd, kubelet, kube-apiserver together | 0.02 | 0.03 |
| the benchmark itself | the rest | 0.00 |

The benchmark uses none of 24-31, so the sibling reading was not the harness
seeing its own threads.

## The change

`scarlet-bench-cpus` is a root service that looks for a benchmark pod every
two seconds. While one exists, everything else is limited to CPUs 0-7 and
16-23, and 8-15 and 24-31 use the `performance` governor. When the pod is
gone, all 32 CPUs are shared again on `powersave`.

Kubelet puts a Guaranteed pod directly under `kubepods.slice`. All other pods
go under `kubepods-burstable.slice` or `kubepods-besteffort.slice`. The
benchmark is the only Guaranteed pod on the machine, so its cgroup is the
signal. The service sets `AllowedCPUs` on those two slices and on
`kubernetes.slice`, `system.slice`, and `user.slice`.

- It is a live cgroup setting. No pod, kubelet, or containerd restarts.
- During a run everything else shares 8 cores, 16 threads.
- Another Guaranteed pod would hold the reservation. Do not create one.
- Kernel threads and interrupts are not moved. They used about 0.05 core.
- Memory bandwidth is still shared.

Install it with sudo, from a terminal:

```sh
ssh -t ethanw@sjc-gpu-01 sh /home/ethanw/scarlet-bench/apply-host.sh
```

Turn it off and on:

```sh
sudo systemctl stop scarlet-bench-cpus     # release now and stop watching
sudo systemctl start scarlet-bench-cpus
journalctl -u scarlet-bench-cpus           # every reserve and release
```

To remove it, delete the import from `/etc/nixos/configuration.nix` and run
`sudo nixos-rebuild switch`.

## Why not the kubelet static CPU manager

An earlier version of this file proposed `cpuManagerPolicy: static` with
`reservedSystemCPUs: 24-31`. By default that policy gives an 8 CPU pod four
whole cores with both threads, not eight cores with idle siblings. It also
needs a kubelet restart and a removed state file.

## What not to change

- Do not set `priorityClassName: batch` on the bench pod. Batch can preempt
  the dev pod.
- Do not raise the bench request to 16 CPU to idle the siblings. The quota
  is 8 CPU and 24 GiB, and a 16 CPU request would not schedule.
- Do not restart the dev deployment or the inference server to apply this.
  A restart drops the prompt cache.
