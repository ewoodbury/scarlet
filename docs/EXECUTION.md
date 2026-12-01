# Execution paths

How a query runs today, at `ca687cad` (#544) on `main`. The target layout is in
`docs/PHYSICAL-V2.md`. Typed admission, layouts, and shape strings stay inventoried
in `docs/ARCHITECTURE.md` and `TestColumnarContract`.

The engine is synchronous. Cats Effect is not a dependency and is not on the execution
path.

## Three backplanes

```text
DistCollection action or Sql.run
        |
        v
DefaultExecutionService
        |
        +-- ColumnarPlanner.tryRun
        |     typed plans  -> ColumnarInterpreter (pair / element kernels)
        |     wide plans   -> WideRun (column batches; hash join/group emit
        |                      one partition per shuffle bucket; sort/limit gather)
        |
        +-- wide special cases when tryRun misses
        |     encode the row child once, then WideRun (same kernels as the hit)
        |     Option B stages only if that path cannot build a physical tree
        |
        +-- MixedJoin / RowBoundary for some typed mixed plans
        |
        `-- otherwise DAGScheduler
              StageBuilder -> ExecutionPlanner -> StageExecutor
              LocalTaskScheduler
```

`PlanWide` is only shuffle classification (`isWide` / `isDirectlyWide`). It is not a
separate logical IR.

SQL is a frontend. `Sql.run` parses a statement in `scarlet-sql` (JSqlParser) and
`SqlConvert` builds wide `DistCollection` methods. The module depends only on
`scarlet-api`. A statement outside the closed set throws, and the message names the node.
There is no SQL optimizer: conversion is one-shot.

## Typed path

A typed `DistCollection` builds specialized `Plan` nodes (filters, maps, pair joins,
`reduceByKey`, typed sorts, and the rest). `DefaultExecutionService` asks
`ColumnarPlanner.tryRun`. On a hit, `ColumnarPlanner.lower` produces a `PhysicalOp` tree
and `ColumnarInterpreter` runs typed kernels in `scarlet-columnar`. Narrow work is fused
when the contract allows it. Parallelism on this path uses `MorselScheduler`, a
process-wide lazy `ForkJoinPool` that is not shut down.

`lower` is all-or-nothing for a plan: a single unsupported node refuses the tree. Some
actions (`tryTake`, `tryCount`, `tryGroupedSum`) have their own entry points.

A miss may still be handled by `RowBoundary` or `MixedJoin` (decode a lowered child and
finish on rows when the decoded partitions match). Every other refused plan goes to
`DAGScheduler`: `StageBuilder` compiles a `StageGraph`, `ExecutionPlanner` runs stages,
and `LocalTaskScheduler` submits tasks on a fixed thread pool sized at construction.
Details of that row scheduler are in `docs/DAGScheduler.md`.

## Wide and SQL path

Wide API methods (`filterColumn`, `compute`, `joinColumns`, `groupColumns`, `sortColumn`,
`limitColumns`, and the rest) build `Plan.Wide*` nodes. SQL reaches the same nodes.

`DefaultExecutionService` special-cases those nodes. It still prefers
`ColumnarPlanner.tryRun`. When lowering succeeds, `WideRun` executes column batches.
Wide filter, project, and compute can stay partition-parallel. A wide hash join or a
keyed group is hash-partitioned into `defaultShufflePartitions` buckets and each
bucket is joined or aggregated in parallel; the action sees one output partition per
bucket. Collect order and `ORDER BY` ties after a keyed group follow that partition
order, not global first-seen order, on both the hit path and the miss path. A
broadcast join, a global group with no key, a sort, and a limit still gather
to one partition.

When `tryRun` of a sort, limit, group, join, or a filter, compute, or project above one
of those misses, `DefaultExecutionService` and `MixedAction` run each row-only child
in the same job, encode those rows to columns once, and finish the remaining wide
operators on `WideRun` — the same kernels as the hit path. `columnarExecution` being
off does not block this path: `WideRun` is called directly, not through
`ColumnarPlanner.tryRun`. A lowerable child is reused without a row round-trip, so
a `Filter(Group(Map))` tree becomes one `WideRun` call after the `Map` is encoded.
When spill is on and a group bucket or a sort estimate is over budget, `WideRun`
decodes that input to numbered rows, calls `WideGroupSpill.fold` or
`WideOrderSpill.sort`, and encodes the result back to a column batch. Option B
stages (`Wide*Stages` / `DAGScheduler`) remain only as a fallback when that path
cannot build a physical tree. A join whose output names are not unique still
returns rows with the original schema after `WideRun` decodes the batches. The
`Wide*Rows` helpers live under test sources only; they are test-only oracles and
are not reachable from `DefaultExecutionService`.

## StageBuilder throws

`StageBuilder` compiles wide sort and limit as Option B gather stages: the child is a
normal stage graph and the order stage reads that output, runs today's `WideOrder`
kernel (or the in-memory comparators for keys the kernel does not cover), and
emits one partition. It is not a shuffle write. The gather stage itself runs inline
on the driver. Shared spill, null-key, and refusal policy is in `docs/SPILL-AND-NULLS.md`. When `spillEnabled` is on and the gathered estimate exceeds
`spillBudgetBytes`, each child partition is sorted as one or more chunked runs,
written through `SpillStore`, and merged with a `spillFanIn` external merge. The
final merge streams into a column builder. Ties break by the original gather index
so the order matches a stable in-memory gather. Spill off, or an estimate at or
under the budget, stays in memory and writes nothing. The child partitions themselves
remain in memory; the budget bounds the sort working set (run chunks and the merge).

`StageBuilder` compiles wide group as an Option B hash-shuffle stage: the child is
written through the existing job-scoped `ShuffleService` as column batches hashed by the group columns
(`createShuffleStageUnified`). Each shuffle slice is aggregated in parallel with
`submitWithRetry` using today's `WideGroup` kernel (or the `GroupList` fold for
shapes the kernel does not cover, including a decimal measure). When
`spillEnabled` is on and a reduce bucket's estimate exceeds `spillBudgetBytes`,
that bucket is spilled through `SpillStore` and folded with the same first-seen
rule. A keyed bucket is streamed per morsel through `HashExchange` into one spill
file per hash piece; each piece is folded as a whole, and a still-oversized piece
is re-split with `partition*Within` up to a depth limit. A single hot key that
cannot split is stream-folded when the measures are mergable, otherwise refused.
A global group is written as one multi-batch file and its partial rows are merged.
The post-exchange shuffle input stays in memory (`LocalShuffleService`), so the
budget bounds only the fold working set. A `Float64` sum folded under spill may
differ from a single in-memory pass in the last bits of the mantissa, because
partial sums are combined. Stores are job-tagged and released by P1.4 cleanup. The driver
concatenates those groups and sorts by first-seen index into one partition. A type
the kernels do not accept is refused up front; it does not crash inside `WideGroup`.

`StageBuilder` compiles a wide hash join and a wide left hash join as Option B
hash-shuffle stages: both children are written through the existing job-scoped
`ShuffleService` as column batches hashed by the join column
(`createShuffleStageUnified`). A first-seen index column travels with each batch
so the driver can restore encounter order after the per-partition probe. Partitioning
follows the key's runtime hash (`HashExchange` for a single int, long, or string
key), so `Int(-1)` and `Long(-1L)` land in different
buckets and must not be mixed in one join; the type gate already refuses a mixed
kind. Each co-partition is probed in parallel with `submitWithRetry` using today's
`WideJoin.probe` kernel when the keys are int or long (the same gate as the
kernel). A broadcast hint, or the existing `JoinCost` rule when the hint is empty,
builds a gather-style stage instead: the left child is read in place (no hash
write), the right child is gathered and broadcast once, and the build (batch plus
hash table) is encoded once and shared read-only across one probe task per left
partition. The driver merges output rows by the probe's first-seen index into one
partition. That partition is `WideColumns` when the output names are unique;
otherwise it stays a row partition with the original names, including a repeated
name when a SQL join keeps both copies of a column. Duplicate right matches for one
left row follow the kernel `HashJoin` order (newest-first in the build chain), which
is the same as the hit path. The old `WideJoinRows` oracle prepends matches and is
not the order contract; that walk is a kernel detail. A type the kernels do
not accept is refused with the historical `join keys are …` message, not a crash
inside `WideJoin`. Right, full, semi, and anti wide joins are not planned.

When `ColumnarPlanner.tryRun` misses and the children also miss,
`DefaultExecutionService` and `MixedAction` send a stageable sort, limit, group,
join, or a filter, compute, or project above one of those (a scan, filter, project,
compute, sort, limit, group, or join) through `DAGScheduler`. An unstageable tree
runs its child as rows in the same job and then applies the production kernel;
the `Wide*Rows` oracles are test-only. A filter, compute, or
project is a new narrow stage after a shuffle or gather, including a broadcast
join; it does not chain onto that stage. This fixes a correctness bug on main
introduced by #533: a broadcast join is `isShuffle=false` with `WideColumnJoinOp`
metadata, so `appendOperation` used to chain a later filter, compute, or project
onto that stage, and `executeStage`'s broadcast arm dropped those ops. Narrow
ops now chain only when `!isShuffle && shuffleMeta.isEmpty`.

## Decline vs ClassCastException

`ColumnarFallback` is a dedicated `RuntimeException`, not a `ClassCastException`
(`ColumnarFallback.scala`). `ColumnarPlanner.tryRun`, `tryCount`, `tryTake`, and
`tryGroupedSum` catch only `ColumnarFallback` and return `None`, which
`DefaultExecutionService` treats as a row-path retry. `RowBoundary`, `MixedJoin`, and
`MixedAction` also rely on that `None`; they do not catch `IllegalArgumentException`.

A user or kernel `ClassCastException` propagates, as does a user `IllegalArgumentException`
from `require()` or an explicit throw in a lambda. Engine decline signals that used to be
`IllegalArgumentException` (`null Int32 pair at row N`, `pair component expected an Int`,
`string pair value expected an Int`) are now `ColumnarFallback`, so the try-paths return
`None`. `ClosedKernelRefusal` still does not extend `ClassCastException` and fails the
action. A checksum match is still not proof that the columnar path ran: a
`ColumnarFallback` decline can rerun on rows without publishing a batch. `TestPlanParity`
and a bench that exists to catch a silent row rerun must not catch `ColumnarFallback`. The
v2 contract can still wrap this in an explicit `Decline` value later.

### Known P1 follow-ups

`RowBoundary.matched` and `MixedAction.prefer` compare an untrusted child's columnar decode
with a row-executor rerun (`RowBoundary.scala` around the `noteChildOracle` path,
`MixedAction.prefer`). A lambda over three rows can therefore run six times when the
compare agrees. This is a known P1 item, not fixed here.

`AggregateBinding.witness` and `IntLongReduce.addsLongs` invoke a user reducer on synthetic
inputs and swallow `ClassCastException` thrown on those probe values. A two-row
`reduceByKey` can therefore call the reducer four times. A `ClassCastException` thrown on a
real data value during the action propagates. This is deferred to v2 (`Decline` value plus a
`KernelCompiler` table). No code change in this step.

## Two pools and process-global state

Columnar morsels run on a `MorselExecutor` (the `MorselScheduler` pool). Row stage tasks
run on `LocalTaskScheduler`. They do not share a pool: a row task may wait on morsel work,
and putting that wait on the same fixed pool can deadlock when every row worker is already
blocked. The runtime reached through `QueryContext` owns both pools and can shut them down
explicitly. Public APIs still use a process-wide compatibility pair (daemon workers, no
required close). `ScarletConf` and `ScarletRuntime` are process-global.
`LocalShuffleService` and `LocalBroadcastService` tag writes with the active `JobScope` id
and drop that job's data when the public action finishes, including when it fails. Untagged
writes (no active job) still live until an explicit `clear()`. `RetryPolicy` retries only
transient failures (`IOException`, `UncheckedIOException`, `TimeoutException`, or types
listed in `retryableExceptions`). Permanent failures are never retried: cancellation, a `MorselPoolClosed` (or any
`NonRetryable`, including `ColumnarFallback` and `ClosedKernelRefusal`), a user
`ClassCastException`, a closed or inaccessible file or channel
(`ClosedChannelException`, `AsynchronousCloseException`, `NoSuchFileException`,
`AccessDeniedException`, `FileSystemException`), and interrupts. These are current
facts, not the v2 contract.

## QueryContext

`QueryContext` carries conf, the runtime task scheduler, shuffle, partitioner, broadcast, a
live view of the conf spill fields, the installed metrics sink, a job id, and the conf-built
retry policy. `DefaultExecutionService` allocates one context per public action and passes
it into the columnar try-paths, mixed and row-boundary fallbacks, and the row
`DAGScheduler`. Public no-context overloads remain on `ColumnarPlanner.lower` / `try*`,
`StageBuilder.buildStageGraph`, and the `ExecutionService` methods; internal
`private[execution]` entry points require an explicit context.

An explicit context is honored for:

- `columnarExecution` on `ColumnarPlanner.lower` / `try*`, `WideSum`, `WideDistinctCount`,
  `WideExtremum`, and `GroupedSumPeel`
- `defaultShufflePartitions` on `StageBuilder` and its stage helpers (row distinct, reduce,
  sort, count-sum, extremum, and shuffle write width), on `ShuffleHandler`, and on the
  columnar exchange width (`ColumnarPlanner.shuffleWidth`) for a distinct, reduce, join, or
  other exchange entered through `lower` / `try*` with that context. A mixed join or cogroup
  that falls back to rows uses the same context, so its partition count matches that width.
- `broadcastJoinThreshold` and `enableSortMergeJoin` on `JoinExecutor`
- `columnarBatchSize` and `threadPoolSize` on `ColumnarPlanner.batchSize` and
  `parallelism` during that same `lower` / `try*` scope, including `layoutOf`

A compatibility default remains so DistCollection, `Sql.run`, and the public
`ExecutionService` methods do not take a context. That default reads `ScarletConf` live: a
mid-action `ScarletConf.set` is still visible. Runtime components (scheduler, shuffle,
partitioner, broadcast) are resolved once when the context is created; a later
`ScarletRuntime.set` or thread-local override is not visible to that action.

`QueryContext.mapMorsels` (and kernel sites that still call `MorselScheduler` during
`lower` / `try*`) dispatch on the context's morsel executor, not the row scheduler. A
thread-local `ScarletRuntime` set on the submitting thread is visible on both row and
morsel workers.

A public action binds `JobScope` to the context's job id. Shuffle and broadcast writes made
under that id, including from row or morsel workers, are released when the action returns
or fails. Leftover `SpillStore` files opened under that id are closed the same way.
`QueryContext.release` is safe to call more than once. After N jobs, including failures,
`LocalShuffleService.storedCount` is zero for those jobs' writes. The default
`ShuffleService.releaseJob` and `BroadcastService.releaseJob` are no-ops. A third-party
service must override `releaseJob` to drop its job-scoped data; otherwise that guarantee
does not hold for that implementation.

`StageExecutor` and `JoinExecutor` submit row tasks with `query.retryPolicy`.

What this does not change:

`WideRun` accepts a context and does not read it yet.

Remaining process-global conf reads, to be taken from the context in a later PR:

- broadcast build budgets in `JoinArms`, `PipelineJoinArms`, `StringOuterArms`, and
  `LongOuterArms`
- `JoinCost`'s `broadcastJoinThreshold` during lowering (execution-time selection already
  uses `JoinExecutor`'s context)
- `LoweringTrace` still gates on `ScarletConf.get.traceLowering`; `lower` itself consults
  `query.conf.traceLowering` before it traces
- sort spill / rank-split helpers in `SelectedSort` and `ColumnarInterpreter` still receive
  `ScarletConf.get`
- `batchSize`, `parallelism`, and `shuffleWidth` fall back to `ScarletConf.get` only when
  called outside a `lower` / `try*` scope (tests and benches)

## Inventory

`TestColumnarContract` is the executable inventory of typed `Plan` shapes. It asserts 251
accepted fixtures, 32 excluded fixtures, and 283 covered in total. Adding a logical node
requires classifying it. That contract does not inventory SQL statements or every wide
operator shape. `TestPlanParity` pins twin typed, wide, and SQL queries: checksum, output
partition count, physical shape, and a batch or fused metric so a silent row rerun fails.
Wide broadcast join, sort, and limit are pinned at one partition. A wide hash join
or group emits one output partition per shuffle partition, hashed on the join or group
key.
`make test-parity-scale`
runs the 1e5 and 1e6 wide variants; they are not in the default suite. An external DuckDB
or Postgres conformance oracle is deferred. Other wide and SQL coverage lives in
`TestSql*`, `TestTpch*`, `TestWide*`, and related suites.
