# Physical v2 target

This is the target design for the wide-fold migration, not a description of the current
tree. Current behavior is in `docs/EXECUTION.md`. The agreed plan is
`sparklet/wide-fold-merged-plan-2026-11-29.md` in `ewoodbury/notes`.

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

**Option B is a miss-only fallback.** `ColumnarPlanner.tryRun` still runs default wide
hits through `WideRun`. When `tryRun` misses (or `columnarExecution` is off), the miss
path encodes the row child once and finishes on those same `WideRun` kernels, so a
keyed hash join or group still emits one partition per shuffle bucket. Option B
stages apply only when that path cannot build a physical tree. When `spillEnabled` is
on and a group bucket or a sort estimate is over budget, `WideRun` calls
`WideGroupSpill` / `WideOrderSpill`. `spillEnabled` stays false by default. A green
`make test-spill` is not default-path proof. Gathered Option B group and hash-join
stages still advertise `PartitioningInfo.unknown(1)` rather than `Hash(n)`; the
shuffle input width stays on `ShuffleInput`.

The first executable step toward this layout is Option B: put today's wide join, group,
sort, and limit on the stage DAG as a per-partition column payload, wrapping the existing
kernels or `WideRun`. Wide sort and limit already land as gather stages that wrap
`WideOrder` (and the in-memory comparators for keys the kernel does not cover).
Wide group lands as a hash-shuffle stage through the existing job-scoped
`ShuffleService`, then aggregates with `WideGroup` or `GroupList`. Wide hash join
and left hash join land as hash-shuffle stages through the same job-scoped service,
then probe with `WideJoin`. A broadcast join is a gather-style stage: the left
child is kept in place and the right child is broadcast once. Wide filter, compute,
and project above a staged join, group, or sort land as a new narrow stage after
that shuffle or gather. A join whose output names are not unique is still staged,
packing later steps as `c$ordinal` and restoring the original schema at output.
`Wide*Rows` live under test sources as oracles and are not reachable from
`DefaultExecutionService`. Wide group and hash-join shuffles write and read
column batches per partition through the job-scoped `ShuffleService` (released
by job cleanup). When `spillEnabled` is on and a post-exchange group bucket or a gathered sort exceeds `spillBudgetBytes`, that work spills through the existing `SpillStore` (job-tagged and released by the same cleanup). The default stays off.

`executionV2` (or a planner mode on `QueryContext`) stays off until a parity harness
compares checksums, partition counts, and evidence that the columnar path actually ran.
The default flips per frontend, not the whole engine. The legacy path stays for one green
CI cycle, then is deleted. `WideRun` still serves the columnar hit path until a later
phase removes it.

## What this target does not do

- It does not make SQL physical plans statically typed. Schema-typed operators with an
  exhaustive `ColumnKind` are the contract.
- It does not flip `spillEnabled` to true as a side effect of the fold. That default stays
  false until a scale harness exists and the change is deliberate.
- It does not add a `scarlet-opt` module yet. Rewrites can land later, still as a frontend
  over `Rel`.
- It does not start decimal from scratch. Fractional literals, decimal divide, and
  grouped decimal sum and count already exist. Remaining decimal work is min, max, and
  distinct; group keys; equality normalized by value and scale; join keys; `LoadKind.Scaled`
  as decimal; and external conformance. `avg(decimal)` is still a float division.

## Freeze

During the migration, a new operator goes on `Rel` / `ColumnOp` and its tests. Do not add
a `Plan.Wide*` node or a production `Wide*Rows` / `WideRun` fold. Existing wide nodes stay
until a later PR removes them. The same rule is in `AGENTS.md`.
