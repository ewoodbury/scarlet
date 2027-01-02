# Cluster benchmark

Change a file here, then run `deploy.sh`. It runs the tests, installs the live
copies, and restarts the drainer. `deploy.sh --check` says whether the live
copies match this checkout.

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
| `first-run` | One fresh JVM per query, engine and repetition, five each | First-run cost: TPC-H Q3, Q9, Q13 at SF10 and ClickBench Q00-Q04 |

`check` and `full` cover 22 TPC-H queries (`Q1`–`Q22`) and 43 ClickBench
queries (`Q00`–`Q42`) unless `part` or `query` narrows that set. A query has
to appear once. `Q15` is both a TPC-H query and a ClickBench query, so a
targeted rerun names the suite.

## Parts

`part` selects the data set. The default is `all`: TPC-H at SF1 plus
ClickBench. `tpch` is TPC-H at SF1 alone, and `click` is ClickBench alone.
`tpch-sf10` is TPC-H at SF10 alone, off by default: `all`, `tpch`, `click`,
and CI runs never select it. Select it with `PROFILE_PART=tpch-sf10`, with
`bench-submit <base> <head> tpch-sf10 [query] [mode]`, or with a manual
workflow run. Named queries narrow it the same way as the other parts:
`PROFILE_QUERY=Q1,Q3` or `bench-submit <base> <head> tpch-sf10 Q1,Q3 target`.
A `target` run needs a query list.

`click-10m` is ClickBench at 10 million rows alone, off by default, using the
`hits10m.parquet` file on the read-only data mount. Select it with
`PROFILE_PART=click-10m` or `bench-submit <base> <head> click-10m [query]
[mode]`. `run.sh` fails, naming the path, when the file is absent, and the
profile fails when the file does not hold exactly 10,000,000 rows; it never
falls back to the 1M file. The run reports the file's real row count.

`click-100m` is full-size ClickBench at 100 million rows alone, off by
default, using the `hits100m.parquet` file on the read-only data mount.
Select it with `PROFILE_PART=click-100m` or
`bench-submit <base> <head> click-100m [query] [mode]`. The same rules as
`click-10m` apply: `run.sh` fails, naming the path, when the file is
absent, and the profile fails when it does not hold exactly 100,000,000
rows; there is no fallback to the 10M or 1M file. The pod holds 24 GiB, so
this part runs on a 16G heap instead of the usual 8G: DuckDB and Scarlet
share it, and the smaller heap ran out of room on the large queries at
10M scale. The host disk and memory were not checked from the dev
container (no `ssh` there); check the mount before generating the file,
which is about 14 GiB uncompressed at the official layout, more than the
synthetic `hitsSelect` layout. A query that does not finish is a result:
the log keeps its `unsupported` reason and the run still scores the rest.

First-run mode (`BENCH_MODE=first-run`) measures a job that runs one query
in a fresh JVM. It launches a new JVM for every query, engine and
repetition: five runs of TPC-H Q3, Q9 and Q13 at SF10 (part `tpch-sf10`)
and five of ClickBench Q00-Q04 (part `click-100m`), against DuckDB in its
own fresh process each time. No warmup and no steady median: the first run
is the measurement. `PROFILE_QUERY` narrows the query list. Results land
in `first-run.tsv` (one row per launch, with the reason when a query did
not finish) and `first-run.md` (median, min, max and spread per revision,
suite, query and engine). Exit 0 when every launch was attempted, 2 when
the CPUs stayed busy through a quiet wait, 1 when a launch never happened.

SF10 data must already be present, as uncompressed Parquet under
`$PROFILE_DIR/tpch-sf-10.0/` (the read-only data mount). `run.sh` checks for
each of the eight tables before building and fails, naming the missing path,
when one is absent. It never falls back to the SF1 data and never generates
SF10 data.

Q1's decimal sums pass 18 digits at SF10 and are supported since #2055, so
SF10 Q1 is scored and timed like every other query. A refusal or failure on
any query fails the run; there is no expected-refusal exemption.

## How a query is called

Both head passes have to be more than 5% beyond both base passes. That alone
is not enough: two launches of one commit differ by about 6% on a quiet
machine, and four passes of a commit against itself then call about six
queries of 65. So every `faster` or `slower` is measured again, four passes of
only the queries still in question, twice. It stands when both repeats agree.
Otherwise the row says `unconfirmed`, which means no change was shown. A gap
of 40% between the closest passes stands without a repeat.

`unstable` means DuckDB moved by more than 15% in both head passes against
both base passes, so the machine changed.

These numbers come from two self-comparisons on 2026-12-27. The estimate for
this rule is 0.1 false calls in a full run. It finds about half of real 20%
changes and nearly all of 40%. A change of 10% is usually missed.

## When the CPUs are busy

Before each timed pass the harness waits up to 10 minutes for three quiet
seconds. It samples CPUs 8-15 and 24-31 once a second during the pass. A
disturbed pass is thrown away and run again, three attempts in all. The first
complete run of each commit is allowed to finish, because it is also the
correctness check. Later attempts are cut short as soon as they are invalid.

When three attempts were not enough, the timing stops there. Both commits
still get a correctness check, and the run exits 2, or 3 when an answer was
wrong. A wrong answer in a discarded attempt fails the run too.

`check` does not wait and does not exit 2. It records `interfered=1`.

`host-cpu.md` names the containers that used those CPUs in each pass, and
`host-cpu.tsv` has every second. `hostwatch.pl` writes them from the host,
because the pod cannot see other containers.

## Build once

The pod keeps a bare mirror in `/cache/scarlet.git` and one worktree per
commit under `/cache/src/`. It fetches every branch and every pull request
head, so a commit only has to be pushed, not merged. sbt exports
`scarlet-bench/Test/fullClasspath` once. Later passes run `java` on that
classpath. A second run of the same commit reuses the cache. The base and the
head do not share a `target/` directory. Each pass records `RAN_SHA` and
refuses to continue when the worktree is not the requested commit.

The timing program, `DuckDbProfile.scala`, `ProfileCompare.scala`, and the
files beside them that they use, is part of the repository it measures. When the two commits have different versions,
the base is built with the head's copy, in `/cache/src/<sha>-p<id>`. Without
that, a change to the program is scored as a change to the engine. When the
base cannot compile the head's copy, it runs its own and `table.md` has a
warning.

## Results

The Job writes `/results/<id>/` on a host path the dev pod can read:

`/data/opencode-state/scarlet-bench-results/<id>/`

`timings.txt` has queue, clone, build, pass, and score seconds. `decision.txt`
is the per-query call. `table.md` is the same table. `exit_code` is the
process status.

| Exit | Meaning |
| --- | --- |
| 0 | The expected queries were scored. Noise is a result, not a failure. |
| 2 | The CPUs stayed busy through every retry. No timing, correctness passed. |
| 3 | New mismatch, missing query, extra query, duplicate row, or a crash. |
| 4 | The logs had no ranked query row. |

Correctness wins over interference, and interference wins over an empty log.
ClickBench Q32 is listed in `known-mismatch.txt` and may disagree on every
pass. Any other mismatch fails the run. A known query that matches on the
base and mismatches on the head also fails. A query that is `unsupported`
on every pass is reported as `unsupported` and does not fail. A head that
becomes unsupported fails. A `check` of one commit against itself has no base,
so an unsupported query fails there unless `known-mismatch.txt` lists it.

## Queue

`enqueue.sh` writes a file under
`/data/opencode-state/scarlet-bench-queue/pending/`. The host drainer
(`queue.sh`) is the only thing that creates a Job. It will not delete a
Running or Pending pod. When a Job has finished, it copies the log to
`scarlet-bench-results/_jobs/` and deletes the Job so the one-pod quota
frees up.

From the dev pod:

```sh
bench-submit <base-sha> <head-sha> [all|tpch|click|tpch-sf10|click-10m] [query] [full|check|target]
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

While a benchmark pod exists, the host service `scarlet-bench-cpus` keeps every
other workload off CPUs 8-15 and 24-31. See `HOST.md`.

## Memory comparison

`memory` is a separate mode. `job.yaml`, `enqueue.sh`, and `full` / `check` /
`target` stay as they are. The drainer renders `job-memory.yaml` only for a
queue item whose mode is `memory`. One job is one engine, one container memory
limit, and a batch of queries. Requests equal limits. The runner reads
`memory.max` and refuses to measure when it is not that quantity.

DuckDB is the native CLI on a read-only tools mount, not the JDBC driver inside
the usual profile JVM. Spark is that same mount, not a Scarlet dependency.
Scarlet is a `java` process on the classpath a 24Gi build job cached. The
measured pod does not run sbt.

Each query is a new process. Its result is on the results volume before the
next query starts. A query with a started file and no done file is recorded as
killed and is not started again in that directory. `memory-close.sh` writes
that record when the container itself is gone.

```sh
memory-enqueue.sh <sha> scarlet 2Gi Q6 --xmx-pct 60 --pool-pct 50 --run 1
memory-enqueue.sh <sha> duckdb 2Gi Q6 --duck-mem-pct 60 --duck-threads 8 --run 1
memory-enqueue.sh <sha> spark 2Gi Q6 --xmx-pct 60 --spark-partitions 8 --run 1
memory-enqueue.sh <sha> build 24Gi "" --settings default
```

TPC-H SF100 is `--scale 100`. The container is 32Gi for Scarlet and DuckDB,
and both use 8 threads. Generate on the host, under `/data`, only when 200 GiB
is free. `DRY_RUN=1` prints the plan and does not generate:

```sh
SCALE=100 DRY_RUN=1 bench/cluster/memory-data.sh
SCALE=100 bench/cluster/memory-data.sh
COPY_TO_BENCH=1 SCALE=100 bench/cluster/memory-data.sh
```

`dbgen` runs as ten steps (`children=10`, `step` 0 through 9) at an 8 GiB
DuckDB limit. The files land in `/data/opencode-state/memory-1183/tpch-sf100`.
Copying them onto the benchmark disk is `COPY_TO_BENCH=1`, and the pod reads
`/data/tpch-sf-100.0`. Q1 through Q22 come from `tpch_queries()`. Five more
statements are written beside them: `S1` sorts `lineitem`, `J1` joins it to
`orders` with no filter, `G1` groups by `l_orderkey`, `W1` is a window over
`lineitem`, and `K1` groups by `l_returnflag` so one key is almost every row.
Each query still records time, peak memory, spill bytes, and the file list in
`<query>.files`. SF100 also records the limits it runs under: 1024 files, 8 GiB
in one store, the 64Gi shared cap, and fan-in 8. The pod deadline is 12 hours
and one query may run for 2 hours. This harness does not start that job.

```sh
memory-enqueue.sh <sha> scarlet 32Gi Q1,Q2,Q3,Q4,Q5,Q6,Q7,Q8,Q9,Q10,Q11,Q12,Q13,Q14,Q15,Q16,Q17,Q18,Q19,Q20,Q21,Q22,S1,J1,G1,W1,K1 \
  --scale 100 --xmx-pct 75 --pool-pct 50
memory-enqueue.sh <sha> duckdb 32Gi Q1,Q2,Q3,Q4,Q5,Q6,Q7,Q8,Q9,Q10,Q11,Q12,Q13,Q14,Q15,Q16,Q17,Q18,Q19,Q20,Q21,Q22,S1,J1,G1,W1,K1 \
  --scale 100 --duck-mem-pct 60 --duck-threads 8
```

`deploy.sh` installs these files with the rest of the harness. Do not edit the
live copies.

## Tests

`test-score.sh` covers the scorer and the sampler. `test-run.sh` drives
`run.sh` with a fake JVM and a local repository. `test-cpus.sh` drives the host
service with a fake cgroup tree. `test-memory.sh` drives the memory mode with
fakes. None of them needs the cluster.
