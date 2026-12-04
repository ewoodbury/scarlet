# Physical v2 target

This is the target design for the wide-fold migration, not a description of the current
tree. Current behavior is in `docs/EXECUTION.md`. The long-term target layout in
`sparklet/physical-consolidation-2026-12-02.md` still holds. The active next-PR
sequence is `sparklet/physical-stage-executor-2026-12-02.md` in `ewoodbury/notes`.
The 2026-11-29 merged plan is historical: Option B is gone, and `WideRun` is the
interim wide executor. Do not follow Phase 2 there.

The fold is consolidation, not a kernel rewrite. Specialized int, long, and string kernels
stay. They are selected by schema and `ColumnKind`. Scala lambdas stay opaque. SQL stays a
frontend.

## Target layout

```text
scarlet-sql (parse / bind only)
scarlet-api (DistCollection; later optional Dataset / Encoder)
        |
        v
   Rel + Schema + Expr + ColumnKind     (scarlet-core)
   Plan.RelOp is a compatibility wrapper
        |
        v
   ColumnOp                             (scarlet-execution)
   PhysicalOp.Columns is the wrapper
        |
        v
   PhysicalStageBuilder -> StageGraph
        |
        v
   StageExecutor + QueryContext
     (conf, scheduler, shuffle, spill, metrics, job id)
        |
        v
   KernelCompiler -> existing scarlet-columnar kernels
```

No new sbt module is required for this layout. `scarlet-columnar` still must not name
`Plan`. The SQL module still depends only on `scarlet-api`.

The wrappers exist because `Plan.scala` and `PhysicalOp.scala` are sealed ADTs near the
1200-line cap. New operators go in `Rel` and `ColumnOp`, not as new `Plan.Wide*` cases.

## Contracts

**Schema.** One `Schema` and `ColumnKind` authority. Every `Rel` and `ColumnOp` node has a
schema: field names, ordinals, nullability, and decimal precision and scale. Empty sources
and empty partitions carry it. A mismatch fails loudly.

**Expr.** One expression algebra: literals, column references, unary and binary operators,
cast, case, function call, and aggregate reference. Type rules live in one place. SQL
three-valued logic for `AND`, `OR`, `NOT`, and `CASE` is an explicit semantic change, not a
silent refactor.

**QueryContext.** A query owns its `ScarletConf`, scheduler, shuffle, broadcast, memory
budget, metrics, and job id. The type now lives in `scarlet-execution`. Entry points
(`DefaultExecutionService`, `ColumnarPlanner` try-paths, `DAGScheduler` / `StageBuilder`,
`WideRun`, and `QueryContext.mapMorsels`) accept a context. DistCollection, `Sql.run`, and
the public `ExecutionService` methods are unchanged: they use
`QueryContext.compatibility`, which reads process-global `ScarletConf` live and resolves
`ScarletRuntime` once at creation. During `lower` / `try*`, `batchSize`, `parallelism`, and
`shuffleWidth` (and `layoutOf`) read that context, and morsel work runs on the context's
morsel executor. The runtime owns both the row pool and the morsel pool but keeps them
separate, because a row task waiting on morsel work in the same fixed pool can deadlock.
Broadcast build budgets, `JoinCost`, `LoweringTrace`'s own flag, and sort rank-split
helpers still read `ScarletConf.get`. Job-scoped shuffle, broadcast, and spill cleanup
runs at the end of each public action. Row-scheduler retries use the context's retry
policy and retry only transient failures. A later pass should stop the remaining kernels
from reading the globals once the context is threaded all the way through.

**Decline.** Lowering returns `Accepted` or `Declined(reason)`. A user
`ClassCastException` is not a fallback signal. `ClosedKernelRefusal` stays a fatal action
failure.

**Null and absence.** One physical representation, documented once. SQL null and a clear
validity bit must not silently diverge from an absence bit used by a typed pair component.
The contract is written before operators start relying on a new meaning.

**Kernels.** A `KernelCompiler` maps `(ColumnKind, operator)` to a typed kernel or a named
decline. Missing combinations do not throw a cast exception. Pair and element specializations
are not folded into a generic row interpreter.

**Row boundary.** Opaque Scala functions are `Rel.RowFunc` (or equivalent) and run on the
row path. A schema boundary may decode to rows and later encode back to columns. Closures
are not inspected into `Expr`.

## Staging

Wide operators run on `WideRun` for both hits and misses. When
`ColumnarPlanner.tryRun` misses (or `columnarExecution` is off), the miss path
encodes the row child once and finishes on those same kernels, so a keyed hash
join or group still emits one partition per shuffle bucket. A plan that cannot
lower is refused; there is no Option B stage DAG. When `spillEnabled` is on and
a group bucket or a sort estimate is over budget, `WideRun` calls
`WideGroupSpill` / `WideOrderSpill`. Hash-join exchange spill uses the same
query conf. `spillEnabled` stays false by default. A green `make test-spill` is
not default-path proof.

`Wide*Rows` live under test sources as oracles and are not reachable from
`DefaultExecutionService`. When `spillEnabled` is on and a group bucket or a
gathered sort exceeds `spillBudgetBytes`, that work spills through the existing
`SpillStore` (job-tagged and released by job cleanup). The default stays off.

`executionV2` (or a planner mode on `QueryContext`) stays off until a parity harness
compares checksums, partition counts, and evidence that the columnar path actually ran.
The default flips per frontend, not the whole engine. `ColumnStage` is the
default production wide executor when lowering hits. `WideRun` remains the
fallback when the stage path declines a tree, the parity oracle, and the path
when `columnStage` is set to false. Construction already goes
through `ColumnLower`. When `ScarletConf.columnStage` is on (the default), a
narrow scan, filter, project, compute, and limit tree, a group, a join, and a
sort run on `ColumnStage` / `StageExecutor`. A limit applies `WideOrder.limit`
to the staged batches in memory and gathers to one partition, without a
shuffle write. A group uses the same WideRun group kernels and
`HashExchange` bucket rule, in memory, and does not write through the
shuffle. A keyed group still emits one partition per shuffle bucket. A hash
join uses the same `WideJoin` kernels and bucket rule as `WideRun`, in
memory, and emits one partition per shuffle bucket; a broadcast join probes
the already-local build and gathers to one partition. Neither join writes
through the shuffle. A sort uses the existing WideRun sort kernels
on the staged batches and emits one partition. The user-visible sort partition
count stays one. Because the result is already one partition, the sort does
not range-shuffle and re-merge the same rows. Group, sort, and live staged
batches share one `MemoryAccount` on the query. `spillEnabled` stays false.
Production actions (collect, take, count, sum, and the tryRun-miss path) go through `ColumnStage` when the flag is on. `WideRun` remains the test oracle and the path when `columnStage` is false. `PhysicalOp.Columns` is not an execution path:
`ColumnStage` and `WideRun` decline it explicitly.

## What this target does not do

- It does not make SQL physical plans statically typed. Schema-typed operators with an
  exhaustive `ColumnKind` are the contract.
- It does not flip `spillEnabled` to true as a side effect of the fold. That default stays
  false until a scale harness exists and the change is deliberate.
- It does not add a `scarlet-opt` module yet. Rewrites can land later, still as a frontend
  over `Rel`.
- It does not start decimal from scratch. Fractional literals, decimal divide, and
  grouped decimal sum and count already exist. Decimal min and max now keep the source
  precision and scale, skip nulls, and are null when nothing was present. A one-key or
  two-key or longer decimal sort lowers onto ColumnStage. SQL UNION ALL of compatible selects lowers onto ColumnStage through the existing union plan. Remaining decimal work is a broader
  external conformance set; a small DuckDB slice now runs in CI. `LoadKind.Scaled` is a decimal at precision 18.
  `avg(decimal)` divides the decimal sum by the present count at the existing decimal quotient
  scale. Distinct, group keys, and join keys use the canonical scaled long, so equal values at
  different scales are one group.

## Freeze

During the migration, a new operator goes on `Rel` / `ColumnOp` and its tests. Do not add
a `Plan.Wide*` node or a production `Wide*Rows` / `WideRun` fold. Existing wide nodes stay
until a later PR removes them. The same rule is in `AGENTS.md`.
