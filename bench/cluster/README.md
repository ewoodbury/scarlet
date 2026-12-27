# Cluster benchmark

One Guaranteed pod in namespace `bench` on `sjc-gpu-01` runs TPC-H SF1 and
ClickBench. The scripts in this directory are the source of truth. The dirty
`sjc-cluster` checkout is not. Namespace, quota, and RBAC are already applied;
`namespace.yaml` and `rbac.yaml` match them.

## Modes

| Mode | What it runs | Use it for |
| --- | --- | --- |
| `check` | Each distinct commit once, warmup 0, one round | Every query still answers |
| `target` | Four passes of the named queries | One query, or a short list |
| `full` | Four passes, warmup 2, rounds 5 | The comparison to keep |

`check` and `full` cover 22 TPC-H queries (`Q1`–`Q22`) and 43 ClickBench
queries (`Q00`–`Q42`) unless `part` or `query` narrows that set. A query has
to appear once. `Q15` is both a TPC-H query and a ClickBench query, so a
targeted rerun names the suite.

A full run whose noise set is 8 queries or fewer runs those queries again
from the cached build. A larger noise set is reported and left alone.

## Build once

The pod keeps a bare mirror in `/cache/scarlet.git` and one worktree per
commit under `/cache/src/<full-sha>`. sbt exports `scarlet-bench/Test/fullClasspath`
once. Later passes run `java` on that classpath. A second run of the same
commit reuses the cache. The base and the head do not share a `target/`
directory. Each pass records `RAN_SHA` and refuses to continue when the
worktree is not the requested commit.

## Results

The Job writes `/results/<id>/` on a host path the dev pod can read:

`/data/opencode-state/scarlet-bench-results/<id>/`

`timings.txt` has queue, clone, build, pass, and score seconds. `decision.txt`
is the per-query call. `table.md` is the same table. `exit_code` is the
process status.

| Exit | Meaning |
| --- | --- |
| 0 | The expected queries were scored. Noise is a result, not a failure. |
| 2 | Another workload ran on CPUs 8–15 or their SMT siblings 24–31. Invalid. |
| 3 | New mismatch, missing query, extra query, duplicate row, or a crash. |
| 4 | The logs had no ranked query row. |

Correctness wins over interference, and interference wins over an empty log.
ClickBench Q32 is listed in `known-mismatch.txt` and may disagree on every
pass. Any other mismatch fails the run. A known query that matches on the
base and mismatches on the head also fails. A query that is `unsupported`
on every pass is reported as `unsupported` and does not fail. A head that
becomes unsupported fails.

## Queue

`enqueue.sh` writes a file under
`/data/opencode-state/scarlet-bench-queue/pending/`. The host drainer
(`queue.sh`) is the only thing that creates a Job. It will not delete a
Running or Pending pod. When a Job has finished, it copies the log to
`scarlet-bench-results/_jobs/` and deletes the Job so the one-pod quota
frees up.

From the dev pod:

```sh
bench-submit <base-sha> <head-sha> [all|tpch|click] [query] [full|check|target]
bench-submit status
bench-submit logs <job> all
```

`rm` refuses a Running or Pending pod.

From a laptop, `submit.sh` SSHes to the host enqueue script. The laptop
kubeconfig is not used.

## Actions

`.github/workflows/bench-cluster.yml` runs on the self-hosted label
`sjc-bench`. A push to `main` queues a `check` of that commit and skips
itself when `main` has already moved, so several merges close together
become one run. `workflow_dispatch` can pass a base, a head, a mode, and a
pull request number. The pull request must belong to `ewoodbury/scarlet`
and its author must be an owner, member, or collaborator. The workflow does
not trigger on `pull_request`, and the runner hook refuses any event that
is not a push or a manual run of `main`. The table is uploaded as an
artifact. The workflow does nothing until it is on `main`.

## CPUs

The pod is not exclusive. See `HOST.md` for the kubelet and governor change
that would reserve CPUs 8–15 and siblings 24–31. That change is not applied.
