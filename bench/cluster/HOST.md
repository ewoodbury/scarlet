# Host changes that are not applied

The measurement pins itself with `taskset -c 8-15`. That is affinity, not a
reservation. This file records the host change that would make those CPUs
quiet. Nothing here has been applied. There is no passwordless sudo on
`sjc-gpu-01`, and a NixOS rebuild needs an approval.

## What the machine is doing now

`sjc-gpu-01` is a Ryzen 9 5900XT, 16 cores and 32 threads.

| CCD | Logical CPUs | SMT siblings |
| --- | --- | --- |
| CCD0 | 0–7 | 16–23 |
| CCD1 | 8–15 | 24–31 |

The bench Job asks for 8 CPU and 24 GiB with requests equal to limits, so it
is Guaranteed. Kubelet `cpuManagerPolicy` is unset, so those 8 CPUs are a CFS
quota. The container cgroup has no exclusive cpuset. `taskset` keeps the JVM
on 8–15, and the threads on 24–31 still share the same physical cores.

The governor is `powersave`. A sample of `scaling_cur_freq` at the start of a
pass has moved between about 1.7 GHz and 3.9 GHz. That sample is one instant
before the queries, not a sustained clock.

The old gate read whole-machine load once, at process start, and refused a
run above 6. A later pass on 2026-12-27 still recorded load 7.41. Whole-machine
load counts the benchmark's own threads, so it cannot tell interference from
the run itself. The harness now samples CPUs 8–15 and their siblings 24–31
before every pass and during every pass, and subtracts the benchmark process.
A run that still sees another workload on those CPUs is marked invalid and
exits 2.

## Change to reserve the benchmark CPUs

Do not reserve 0–7 and 16–31. That leaves only CPUs 8–15 for every pod.
Inference requests 8 CPUs (limit 16) and the dev pod requests 4 (limit 8), so
that reservation would starve them.

A reservation that leaves CCD0 for the other pods:

1. Set kubelet `cpuManagerPolicy` to `static`. A Guaranteed pod with a whole
   number of CPUs then gets exclusive CPUs. The bench pod already requests 8.
   Static policy does not by itself choose CCD1. If the script kept a
   hardcoded `taskset -c 8-15` and the manager assigned a different set, the
   process would be pinned to the intersection and could lose CPUs. After
   this change the script should read the cgroup cpuset it was given instead
   of forcing 8–15.
2. Set `reservedSystemCPUs` to `24-31`. Those are the SMT siblings of the
   benchmark cores. Reserving them keeps other pods off the sibling threads.
   It does not stop the manager from handing 8–15 to a different Guaranteed
   pod. CCD0 (0–7 and 16–23) is 16 logical CPUs, which is enough for the
   inference pod and the dev pod if they are the ones placed there.
3. Set the governor of the benchmark CPUs to `performance`. The current
   governor is `powersave`. Prefer a per-CPU governor over a machine-wide
   change if inference should stay on powersave.

`isolcpus=8-15,24-31` would also keep the scheduler off those threads, and
the bench cgroup would then need permission to use them. That is a kernel
command line change, not a kubelet setting, and it is easier to get wrong
than the two kubelet settings above.

## What not to change

- Do not set `priorityClassName: batch` on the bench pod. Batch can preempt
  the dev pod.
- Do not raise the bench request to 16 CPU to idle the siblings. The quota
  is 8 CPU and 24 GiB, and a 16 CPU request would not schedule.
- Do not restart the dev deployment or the inference server to apply this.
  A restart drops the prompt cache.
