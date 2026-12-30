# Execution paths

How a query runs today, after #1627. The target layout is in `docs/PHYSICAL-V2.md`.
The next-PR sequences recorded in `ewoodbury/notes` (`sparklet/physical-stage-executor-2026-12-02.md`
and its successor `physical-next-2026-12-03.md`) are historical records of landed work; the
first names itself historical in its status line. Typed admission, layouts, and shape strings stay inventoried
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
        +-- Executor.act / PhysicalPlanner.accepted
        |     typed plans -> RunNarrow/RunAggregate/RunJoin/RunSort/RunAction arms
        |     wide Rel    -> ColumnLower builds PhysicalOp.Wide* nodes;
        |                    Executor, the only wide executor; StageExecutor
        |                    is the row stage DAG only. A tree Executor does
        |                    not accept is refused. Hash join/group emit one
        |                    partition per shuffle bucket; sort/limit gather.
        |                    Scan joins with a group run through StreamedJoin
        |                    instead of materializing the join output.
        |
        +-- PhysicalPlanner.partitions / fallback for wide Rel misses
        |     finish refused operators from rows, or lower a column scan built
        |     from the child rows; refuse if no physical tree builds
        |
        +-- RowBoundary for mixed row/column plans
        |     decode a lowered child, verify it against the row executor, then
        |     run the row operator; or decode one lowered join side
        |
        `-- otherwise DAGScheduler
              StageBuilder -> ExecutionPlanner -> StageExecutor
              LocalTaskScheduler
```

SQL is a frontend. `Sql.run` parses a statement in `scarlet-sql` (JSqlParser) and
`SqlConvert` builds wide `DistCollection` methods. The module depends on
`scarlet-api` and `scarlet-columnar`. A statement outside the closed set throws, and the message names the node.
`SqlBind` always rebuilds the wide plan from `Rel`. `optimize` is on by default. `Optimize.simplify` pushes a filter under a project when the output column is one input column, under a join to the side that owns the column (a right-side filter stays above a left join), under a group when the predicate is a key, and under a compute when the predicate is not the new column. It drops an inner project column the outer project does not read, and unread join columns except the keys. A compute whose inputs are literals folds to a literal column, and a filter that is always true is dropped. `Optimize` does not reorder joins. `ColumnLower` does, through `JoinCost`: an unhinted inner join whose both sides have a known row count puts the smaller side on the right and projects back to the original output, and a build side within the broadcast budget (`broadcastJoinThreshold` by row count, or `broadcastBuildBudgetBytes` for a streamed scan) is broadcast; a left join is not reordered. There is no further cost model. An ungrouped count, sum, min, or max is computed on the simplified plan, and that same plan is attached.

## Typed path

A typed `DistCollection` builds specialized `Plan` nodes (filters, maps, pair joins,
`reduceByKey`, typed sorts, and the rest). `DefaultExecutionService` calls `Executor.act` with a
typed action (collect, count, sum, take, grouped sum). `Executor.act` lowers through
`PhysicalPlanner.accepted` / `lower`, which produces a `PhysicalOp` tree — the decision rows live
in the family planners `PlanNarrow`, `PlanJoin`, `PlanAggregate`, and `PlanSort`, on the shared
binder core `PlanInfo` — and `Executor` runs typed kernels in `scarlet-columnar` through
`RunNarrow`, `RunAggregate`, `RunJoin`, `RunSort`, and `RunAction`. Narrow work is fused when the
contract allows it. Parallelism on this path uses `MorselScheduler`, a process-wide lazy
`ForkJoinPool` that is not shut down.

`lower` is all-or-nothing for a plan: a single unsupported node refuses the tree. Count, take,
and grouped sum have their own action entries on `Executor.act`; a miss may still be handled by
`RowBoundary` or the row path.

`RowBoundary` is the mixed row/column boundary: it decodes a lowered child and finishes the row
operator when the decoded partitions match the row executor's rows, decodes one lowered side of
a join and runs the join on rows when the decoded multiset matches, or splits `mapPartitions`
and `take`/`count` after a columnar miss. Every other refused plan goes to `DAGScheduler`:
`StageBuilder` compiles a `StageGraph`, `ExecutionPlanner` runs stages, and `LocalTaskScheduler`
submits tasks on a fixed thread pool sized at construction. Details of that row scheduler are in
`docs/DAGScheduler.md`.

A typed `keys` or `values` is the one element `Rel` that is a project:
`Rel.Project(Rel.ElemScan(), ..., Some(ColumnPick.Key | Value))` names the pair column and
stores the child plan as its one source. A picked project is an element node; `PhysicalPlanner`
does not lower it, and `Optimize` leaves it unchanged.

## Wide and SQL path

Wide API methods (`filterColumn`, `compute`, `joinColumns`, `groupColumns`, `sortColumn`,
`limitColumns`, and the rest) build one `Plan.RelOp` holding a `Rel` tree. SQL reaches the
same nodes.

`DefaultExecutionService` hands a `Plan.RelOp` to `PhysicalPlanner`, which lowers it
through `ColumnLower` to the `PhysicalOp.Wide*` nodes the executor runs. When
lowering succeeds, `Executor` runs a narrow scan, filter, project,
compute, and limit tree, a group, a join, and a sort as stages of column
batches. It is the only wide executor; a tree it does
not accept is refused. `StageExecutor` belongs to the row stage DAG
(`DAGScheduler`), not to this path. A limit applies
`WideOrder.limit` to those batches in memory and gathers to one partition,
without a `ShuffleService` write. A
group uses the `WideGroup` kernels and `HashExchange` bucket rule, in
memory; a keyed group emits one partition per shuffle bucket. A hash join uses the `WideJoin` kernels
and bucket rule, in memory, and emits one partition per shuffle
bucket; a broadcast join probes the already-local build and gathers to one
partition. Neither join writes through the shuffle. A sort uses the `WideOrder` sort
kernels on the staged batches and emits one partition.
The user-visible sort partition count stays one; this does not change that
parity pin. Because the result is already one partition, the sort does not
range-shuffle and re-merge the same rows. The action decodes once at the end.

Two shapes shortcut the staged plan. A group over a tree of inner joins on a
scan runs through `StreamedJoin`: the right sides are read and hashed first,
then each scan worker takes one 4,096-row batch at a time through the filters
and probes (`ChunkPipe`, `JoinProbe`, `JoinIndex`) into its own group table
(`FusedScanGroup`, `OpenGroup`), with the batch still in cache. Nothing
between the scan and the group is written out for a whole table. Streaming is
off when `query.memory.enabled` or `spillEnabled` is on; `enabled` follows
`spillEnabled`, so a memory limit alone does not turn it off. A streamed scan
also takes a `RuntimeFilter` built from the build side: a hashed filter for a
build of at most 262,144 rows or 200,000 distinct keys, or an exact bitmap
when the scan has at least four times as many rows as the build. The right
side of a left join is grouped by its join key before the join
(`GroupBelowJoin`) when the rows repeat keys at least three to one on both
sides. Single-string-key counts fold into an array at the string's dictionary
id (`CountTexts`), and a group whose keys repeat in nearby rows folds those
rows before the exchange (`LocalGroup`); a group on keys already ordered in
the file uses `ClusteredGroup` instead of shuffling.

Wide filter, project, and compute can stay partition-parallel. A wide hash join or a
keyed group is hash-partitioned into `defaultShufflePartitions` buckets and each
bucket is joined or aggregated in parallel; the action sees one output partition per
bucket. Collect order and `ORDER BY` ties after a keyed group follow that partition
order, not global first-seen order, on both the hit path and the miss path. A
broadcast join, a global group with no key, a sort, and a limit still gather
to one partition.

When a wide operator does not lower, `PhysicalPlanner.fallback` runs its children and finishes
that operator: a row filter, limit, or sort stays on rows, a compute, join, or group builds a
column scan from the child partitions and lowers through `ColumnLower` to `Executor.partitions`
(the same kernels as the hit path), and a shape it still cannot accept is refused. There is no
second wide plan node. When spill is on and a group bucket or a sort estimate is over budget,
`ColumnSpill` decodes that input to numbered rows, calls `WideGroupSpill.fold` or
`WideOrderSpill.sort`, and encodes the result back to a column batch. A plan that still cannot
lower is refused: `StageBuilder` no longer compiles wide operators onto the stage DAG. A join
whose output names are not unique still returns rows with the original schema after `Executor`
decodes the batches. The `Wide*Rows` helpers live under test sources only; they are test-only
oracles and are not reachable from `DefaultExecutionService`.

Group, sort, and live staged column batches reserve on the query's one
`MemoryAccount`. Spill is still off unless `spillEnabled` is set; the default
stays false. A later operator on the same query sees the live working set when
deciding whether an estimate is over `spillBudgetBytes`.

## Spill on Executor

Shared spill, null-key, and refusal policy is in `docs/SPILL-AND-NULLS.md`. When
`spillEnabled` is on and a sort estimate exceeds `spillBudgetBytes`, each child
partition is sorted as one or more chunked runs, written through `SpillStore`,
and merged with a `spillFanIn` external merge. The final merge streams into a
column builder. Ties break by the original gather index so the order matches a
stable in-memory gather. Spill off, or an estimate at or under the budget, stays
in memory and writes nothing. The child partitions themselves remain in memory;
the budget bounds the sort working set (run chunks and the merge).

When `spillEnabled` is on and a group bucket's estimate exceeds `spillBudgetBytes`,
that bucket is spilled through `SpillStore` and folded. A keyed bucket is
streamed per morsel through `HashExchange` into one spill file per hash piece;
each piece is folded as a whole, and a still-oversized piece is re-split with
`partition*Within` up to a depth limit. A single hot key that cannot split is
stream-folded when the measures are mergable, otherwise refused. A global group
is written as one multi-batch file and its partial rows are merged. The budget
bounds the fold working set. A `Float64` sum folded under spill may differ from
a single in-memory pass in the last bits of the mantissa, because partial sums
are combined. Stores are job-tagged and released by P1.4 cleanup. A type the
kernels do not accept is refused up front; it does not crash inside `WideGroup`.

`WideGroupSpill` and `WideOrderSpill` still operate on numbered rows; `ColumnSpill`
decodes a column batch, calls those helpers, and encodes the result back. The
in-memory fold and sort helpers live in `WideGroupFold` and `WideOrderSupport` so
spill does not depend on a stage DAG.

## StageBuilder

`StageBuilder` still compiles typed plans (`groupByKey`, `sortBy`, cogroup, and
the rest) onto the row stage DAG. A `Plan.RelOp` subtree that reaches
`buildStageGraph` (for example a typed filter of a wide join) is materialized
on `Executor` and attached as a source. A wide plan that cannot lower is
refused.

## Decline vs ClassCastException

`ColumnarFallback` is a dedicated `RuntimeException`, not a `ClassCastException`
(`ColumnarFallback.scala`). `Executor.act` catches only `ColumnarFallback` and returns `None`,
which `DefaultExecutionService` treats as a row-path retry. `RowBoundary` also relies on that
`None`; it does not catch `IllegalArgumentException`.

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

`RowBoundary.matched` compares an untrusted child's columnar decode with a row-executor rerun
(`RowBoundary.scala` around the `noteChildOracle` path). A lambda over three rows can therefore
run six times when the compare agrees (once per row on the columnar decode and once per row on
the row oracle). This is a known P1 item, not fixed here.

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
required close). A `MorselScheduler` pool worker drops its `HashAggregate` sum holder and its
`HashCount` tables when its task returns, but a `LongHashReduce` table of at most 65536 slots
(`retainSlots`) stays on that worker thread for the next reduce with the same operator; a larger
table is dropped. The retention is bounded per worker thread and is not evicted on idle — the
thread outlives the call. `ScarletConf` and `ScarletRuntime` are process-global.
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
`DAGScheduler`. Public no-context overloads remain on `PhysicalPlanner.lower` / `try*`,
`StageBuilder.buildStageGraph`, and the `ExecutionService` methods; internal
`private[execution]` entry points require an explicit context.

An explicit context is honored for:

- `columnarExecution` on `PhysicalPlanner.lower` / `try*`, `WideSum`, `WideDistinctCount`,
  `WideExtremum`, and `GroupedSumPeel`
- `defaultShufflePartitions` on `StageBuilder` and its stage helpers (row distinct, reduce,
  sort, count-sum, extremum, and shuffle write width), on `ShuffleHandler`, and on the
  columnar exchange width (`PhysicalPlanner.shuffleWidth`) for a distinct, reduce, join, or
  other exchange entered through `lower` / `try*` with that context. A mixed join or cogroup
  that falls back to rows uses the same context, so its partition count matches that width.
- `broadcastJoinThreshold` and `enableSortMergeJoin` on `JoinExecutor`
- `columnarBatchSize` and `threadPoolSize` on `PhysicalPlanner.batchSize` and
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

`Executor` reads the query context: join and group width come from
`query.conf.defaultShufflePartitions`, bucket work runs on `query.mapMorsels`, and
group, sort, and hash-join exchange spill use `query.conf`. A join whose payload
names are not unique keeps that schema on the miss fallback.

Those same `lower` / `try*` scopes now also take broadcast build budgets, `JoinCost`'s
`broadcastJoinThreshold`, `LoweringTrace`'s `traceLowering` flag, and the sort spill /
rank-split helpers in `SelectedSort` and `RunSort` from the active query conf.
`batchSize`, `parallelism`, and `shuffleWidth` still fall back to `ScarletConf.get` only
when called outside a `lower` / `try*` scope (tests and benches).

An explicit `QueryContext.of` holds its own metrics sink. Notes taken under that job,
including on worker threads, go to that sink, so two concurrent explicit jobs do not share
counts. A compatibility context still reads the process-wide installed sink live, which is
what `ColumnMetrics.withSink` around a public action expects.

## Inventory

`TestColumnarContract` is the executable inventory of typed `Plan` shapes. It asserts 254
accepted fixtures, 35 excluded fixtures, and 289 covered in total. Adding a logical node
requires classifying it. That contract does not inventory SQL statements or every wide
operator shape. `TestPlanParity` pins twin typed, wide, and SQL queries: checksum, output
partition count, physical shape, and a batch or fused metric so a silent row rerun fails.
Wide broadcast join, sort, and limit are pinned at one partition. A wide hash join
or group emits one output partition per shuffle partition, hashed on the join or group
key.
`make test-parity-scale`
runs the 1e5 and 1e6 wide variants; they are not in the default suite. The `Plan parity scale`
workflow runs that same main nightly and on demand; it is not a pull-request gate, and it does
not run 1e7. `TestDuckConformance` runs a small in-memory DuckDB oracle on counts, grouped sums, joins, TPC-H queries, decimal and window functions, set operations, casts, null predicates, and string functions; a Postgres oracle is still deferred. Other wide and SQL coverage lives in
`TestSql*`, `TestTpch*`, `TestWide*`, and related suites.
