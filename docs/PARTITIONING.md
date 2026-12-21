# Partitioning reference

How a JVM host changes or observes partitions with `repartition`, `coalesce`, `partitionBy`, and
`mapPartitions`, and what the engine guarantees about partition counts, row order, shuffles,
defaults, and threads. Every claim cites `origin/main` (`ae475c65`); docs only, this document adds
no API. Citations without a module prefix are relative to
`modules/scarlet-api/src/main/scala/com/ewoodbury/scarlet/api/` (`DistCollection.scala`,
`DistCollectionActions.scala`, `DistCollectionSource.scala`, `DistCollectionColumnar.scala`),
`modules/scarlet-core/src/main/scala/com/ewoodbury/scarlet/core/` (`Plan.scala`, `ScarletConf.scala`,
`WideSchema.scala`, `WideColumns.scala`, `MorselExecutors.scala`),
`modules/scarlet-execution/src/main/scala/com/ewoodbury/scarlet/execution/` (`StageBuilder.scala`,
`StageBuilderParts.scala`, `Operation.scala`, `ShuffleHandler.scala`, `ExecutionPlanner.scala`,
`StageExecutor.scala`, `Stage.scala`, `StageFromOp.scala`, `PhysicalPlanner.scala`, `PlanNarrow.scala`,
`PartitioningInfo.scala`, `StageGraphValidation.scala`, `DefaultExecutionService.scala`,
`RowBoundary.scala`, `DAGScheduler.scala`, `ScarletEngineRuntime.scala`), or
`modules/scarlet-runtime/src/main/scala/com/ewoodbury/scarlet/runtime/` (`ScarletRuntime.scala`,
`api/ShuffleService.scala`, `api/TaskScheduler.scala`, `local/HashPartitioner.scala`,
`local/LocalShuffleService.scala`, `local/LocalTaskScheduler.scala`), as named. The programmatic
method catalog is [DISTCOLLECTION-API.md](DISTCOLLECTION-API.md); wide columns and cells are
[COLUMN-KINDS.md](COLUMN-KINDS.md); SQL grouping and window partitioning are
[SQL-REFERENCE.md](SQL-REFERENCE.md); spill is [SPILL-AND-NULLS.md](SPILL-AND-NULLS.md).

## Observing partition count and order

`DistCollection` has no public `getNumPartitions` method. For wide rows, the public equivalent is
`collectColumns().length`: `collectColumns` returns one `ColumnarBatch` per result partition, and a
partition produced on the row path is packed into columns without changing its rows
(`DistCollectionActions.scala:39-46`, :71-73; `DistCollectionColumnar.scala:5-23`).
`openColumns().toVector.length` sees the same batches (`DistCollectionActions.scala:55-62`). For other element types there is no public action that returns partition boundaries directly; `aggregate` runs `seqOp` per partition (`DistCollectionActions.scala:159-172`) and `mapPartitions`
runs its function once per partition (`RowBoundary.scala:146-156`). `collect()` flattens partitions
in partition order and preserves within-partition order (`DAGScheduler.scala:30-31`;
`DistCollectionActions.scala:24-29`; `TaskScheduler.scala:9-21`).

All source factories split their input into exactly `numPartitions` contiguous ranges; the first `length % numPartitions` ranges receive one extra element, and empty input produces exactly `numPartitions` empty partitions (`DistCollectionSource.scala:101-120`; `DistCollection.scala:550-564`, :629-636). Every factory requires a positive count (`DistCollectionSource.scala:12`, :112).

## Operations

| Call | Element type | Output partitions | Shuffle | Output partitioning metadata |
| --- | --- | --- | --- | --- |
| `mapPartitions(f)` | Any `A`; `f: Iterator[A] => Iterator[B]` | One output partition per input partition, same count | No | Narrow; drops range and ordering, keeps hash (`PartitioningInfo.scala:55-66`; `StageBuilderParts.scala:236-237`) |
| `repartition(n)` | Any `A` | Exactly `n` | Shuffle unless upstream is non-hash at width `n`; then bypassed identity | Shuffle: `Unknown(n)`. Bypass: upstream description kept (`PartitioningInfo.scala:33-40`; `StageBuilderParts.scala:189-191`, :242-246) |
| `coalesce(n)` | Any `A` | Exactly `n` | Always a shuffle in this implementation | `Unknown(n)` (`StageBuilder.scala:678-705`; `StageBuilderParts.scala:189-191`, :248-249) |
| `partitionBy(n)` | Only `(K, V)` pairs (`A =:= (K, V)`) | Exactly `n` | Shuffle unless upstream is already hash-partitioned at width `n` | `Hash(n, Seq(0))` (`PartitioningInfo.scala:183-188`; `StageBuilderParts.scala:183-186`, :239-240) |

The calls are lazy plan nodes (`DistCollection.scala:248-254`, :304-323; `Plan.scala:34-74`).
Widths must be positive and at most `1_000_000`; invalid widths are rejected by stage-graph
validation (`PartitioningInfo.scala:68-91`, :169; `StageGraphValidation.scala:83-94`;
`StageBuilderParts.scala:258-267`). `count()` on `repartition`, `coalesce`, or `partitionBy` returns
the child count and writes no shuffle; `mapPartitions` is not peeled because it can change the row
count (`DefaultExecutionService.scala:458-477`).

### `repartition`

`repartition(n)` builds `Plan.RepartitionOp` (`DistCollection.scala:304-309`; `Plan.scala:37-48`).
`StageBuilder` bypasses the shuffle only when upstream partitioning exists and
`matchesNonHashWidth(n)` is true: the width matches and the distribution is not `Hash`
(`Operation.scala:239-241`; `PartitioningInfo.scala:33-40`). The bypass appends an identity
`RepartitionOp` and keeps the upstream description, including range and ordering if present
(`StageBuilder.scala:649-661`; `StageFromOp.scala:27`; `StageBuilderParts.scala:242-246`). A
same-width upstream `Hash` still shuffles, because key hash is not element hash.

Otherwise it creates `RepartitionWideOp(n)` (`StageBuilder.scala:662-675`). The upstream stage is
written with `DownstreamRepartition(n)` (`ExecutionPlanner.scala:34-37`, :222-223). The writer
flattens the upstream partitions in order, pairs each element with `()`, and hash-partitions by the
element through the configured partitioner into `n` buckets (`ShuffleHandler.scala:219-247`). The
local default partitioner uses `floorMod(hashOf(element), n)`, with a null element hashing to `0`
(`HashPartitioner.scala:5-16`). The stage unwraps each bucket back to elements
(`StageExecutor.scala:144-145`, :338-344). `LocalShuffleService` pre-creates every bucket, including
empty ones, and appends in upstream partition and row order, so each bucket keeps original relative
order (`LocalShuffleService.scala:32-49`).
Output partitions are read in index order `0 until n`, so cross-partition order is bucket order,
not original order (`StageExecutor.scala:49-59`). For wide rows the element hashed is the whole
`WideRow` value, not a selected column.

### `coalesce`

`coalesce(n)` builds `Plan.CoalesceOp` (`DistCollection.scala:311-316`; `Plan.scala:50-62`). It is
currently implemented through the same shuffle as `repartition`: `Operation.canBypassShuffle`
returns false for coalesce (`Operation.scala:243-245`), `StageBuilder` always creates
`CoalesceWideOp(n)` (`StageBuilder.scala:678-705`), and the writer and unwrap are the same
(`ExecutionPlanner.scala:34-37`, :222-223; `ShuffleHandler.scala:219-247`; `StageExecutor.scala:144-145`,
:338-344). Thus it always moves rows by element hash, produces exactly `n` partitions including
empty buckets, and preserves relative input order only within each bucket.

The `CoalesceOp` scaladoc says `numPartitions` must be positive and at most the current partition
count (`Plan.scala:57-58`). Neither the API method nor `StageBuilder` checks that upper bound; the
same shuffle path runs for any positive target up to the stage cap (`StageBuilder.scala:678-705`;
`PartitioningInfo.scala:68-91`).

### `partitionBy`

`partitionBy[K, V](n)` requires `(K, V)` evidence and builds `Plan.PartitionByOp` over the pair
plan (`DistCollection.scala:318-323`; `Plan.scala:64-74`). It uses the runtime's configured
partitioner (`DistCollection.scala:319-320`); the local default is `HashPartitioner`, which hashes
the key only, uses `floorMod` for negative hashes, and routes a null key to partition `0`
(`HashPartitioner.scala:5-16`; `LocalShuffleService.scala:32-47`). The shuffle write is key-hashed
into `n` partitions (`ShuffleHandler.scala:77-86`; `ExecutionPlanner.scala:31-33`, :218-221), and
the `PartitionByWideOp` stage is an identity pass-through because the write already partitioned
the pairs (`StageExecutor.scala:148-151`). Null keys are not rejected by the shuffle service; a
consumer such as `groupByKey` applies its own null-key rule.

If upstream is already hash-partitioned at the same width `n`, the shuffle is bypassed with an
identity `PartitionByLocalOp` and `Hash(n)` metadata (`Operation.scala:236-237`;
`StageBuilder.scala:620-632`; `StageFromOp.scala:26`; `StageBuilderParts.scala:239-240`). Because
keyed aggregations check `defaultShufflePartitions` for bypass, `partitionBy` at that width lets a
following `groupByKey` or `reduceByKey` skip its shuffle (`Operation.scala:227-237`;
`StageBuilder.scala:839-849`). Output partitions are read in index order `0 until n`, and rows
within one key's bucket keep input order (`StageExecutor.scala:49-59`; `LocalShuffleService.scala:42-47`).

### `mapPartitions`

`mapPartitions(f)` is a lazy narrow `Plan.MapPartitionsOp` (`DistCollection.scala:248-254`;
`Plan.scala:34-35`). It never shuffles and keeps the partition count: one output partition is
produced for every input partition, even when `f` yields zero or several rows (`Stage.scala:52-60`;
`StageBuilder.scala:385`; `RowBoundary.scala:146-156`). `f` receives an iterator over one
partition's rows and its yielded order is the output order within that partition; partition order
across the result stays the input partition order (`TaskScheduler.scala:9-21`;
`LocalTaskScheduler.scala:80-100`).

`DefaultExecutionService` routes `Plan.MapPartitionsOp` to `RowBoundary.tail`
(`DefaultExecutionService.scala:147-148`). A bare source passes its stored partitions directly
(`RowBoundary.scala:158-160`). For a non-source child, the boundary may decode a columnar child,
but keeps it only when its rows equal the row executor's rows in order; otherwise the child runs on
rows (`RowBoundary.scala:161-167`). The user function always runs as a row function, once per
partition (`RowBoundary.scala:151-156`). `mapPartitions` drops range and ordering metadata and
keeps hash metadata (`StageBuilderParts.scala:236-237`; `PartitioningInfo.scala:55-66`). Unlike the
three shuffle calls, `count()` runs `f` because `f` can change row count
(`DefaultExecutionService.scala:458-477`).

## Wide rows vs typed and pair collections

`repartition`, `coalesce`, and `mapPartitions` accept any element type `A`; `partitionBy` accepts
only pairs (`DistCollection.scala:304-323`). A `WideRow` is a final case class of fields and cells
(`WideSchema.scala:280`). Wide columns are built from `WideInput` and `DistCollection.ofColumns`
slices the same schema across partitions, including empty slices (`WideColumns.scala:35-46`, :65-79;
`DistCollection.scala:629-636`; `DistCollectionSource.scala:80-86`). On `origin/main`, `ColumnKind`
and `Cell` include `Date` and `Timestamp` (days since 1970-01-01 and microseconds without a zone),
and `WideInput` has `dates`/`timestamps` and nullable builders (`WideSchema.scala:21-23`, :267-278;
`WideColumns.scala:253-272`). These four row operations do not inspect column kinds: they hash or
pass the whole `WideRow` value, so date and timestamp columns move with the row like any other
column.

The wide-row difference is in observation and hashing, not in a separate partitioning algorithm:
`repartition` and `coalesce` hash the whole `WideRow` (`ShuffleHandler.scala:219-241`), and
`partitionBy` cannot be called on `WideRow` because it is not a pair. On pairs, `partitionBy`
hashes only the key, while `repartition` and `coalesce` hash the whole tuple. None of these four
plans lowers to a columnar kernel: `PlanNarrow.lower` accepts only sources, and `PhysicalPlanner`
falls back to the row path (`PlanNarrow.scala:32-36`; `PhysicalPlanner.scala:645-650`); the
contract fixtures list `mapPartitions`, `repartition`, `coalesce`, and `partitionBy` as excluded
shapes
(`modules/scarlet-tests/src/test/scala/com/ewoodbury/scarlet/execution/TestColumnarContract.scala:887-895`).
For wide rows, `collectColumns()` exposes the row-path partitions as batches; for typed and pair
collections there is no `collectColumns`, so
partition boundaries are only observable through per-partition actions such as `aggregate`
(`DistCollectionActions.scala:39-46`, :159-172).

## Defaults, threads, and spill

`ScarletConf.defaultShufflePartitions` defaults to `4` and `threadPoolSize` defaults to `4`; both
must be positive (`ScarletConf.scala:9-13`, :141-146). The default shuffle width is used where an
operation does not take an explicit width, for example keyed group attachment
(`StageBuilder.scala:827-849`), cogroup (`StageBuilder.scala:712-729`), joins
(`StageBuilderParts.scala:119-130`), and default shuffle writes (`ShuffleHandler.scala:27-31`).
`repartition(n)`, `coalesce(n)`, and `partitionBy(n)` use their explicit argument instead
(`StageBuilder.scala:620-705`; `StageBuilderParts.scala:159-175`). SQL grouping and window
partitioning are described in [SQL-REFERENCE.md](SQL-REFERENCE.md).

`threadPoolSize` bounds concurrency, not partition count. Each stage submits one task per input
partition and collects results in input order (`StageExecutor.scala:159-168`;
`LocalTaskScheduler.scala:80-100`), and a shuffle stage reads one partition per index `0 until n`
(`StageExecutor.scala:49-59`). The local scheduler is a fixed thread pool sized by
`threadPoolSize` (`LocalTaskScheduler.scala:28-43`, :136-147). The process-wide runtime builds its
row scheduler from `ScarletConf.get.threadPoolSize` at initialization (`ScarletRuntime.scala:24-34`),
and the compatibility morsel executor is sized from the active conf when created
(`MorselExecutors.scala:38-50`). A `ScarletEngine` builds an owned scheduler and a separate owned
morsel pool from its immutable conf, or borrows a host executor; the two pools stay separate
(`ScarletEngineRuntime.scala:23-37`; `ScarletRuntime.scala:8-16`).

Spill is not part of these four operators: none of `StageBuilder`, `ShuffleHandler`,
`ExecutionPlanner`, `StageExecutor`, or `Stage.mapPartitions` reads `spillEnabled` for them.
`LocalShuffleService` stores shuffle data in an in-memory concurrent map
(`LocalShuffleService.scala:26-27`, :51-58), and `mapPartitions` runs over an in-memory partition
(`Stage.scala:52-60`). Spill applies to other wide kernels; see [SPILL-AND-NULLS.md](SPILL-AND-NULLS.md).

## Example

A complete program outside `com.ewoodbury.scarlet`, compiled and run against the built modules on
JDK 17. It repartitions wide rows and then coalesces them, printing each result's partition count,
per-partition sizes (from `collectColumns()`), and collected rows.

```scala
package example174

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.{Cell, WideInput, WideRow}

object PartitioningExample:
  def main(args: Array[String]): Unit =
    val source = DistCollection.ofColumns(
      Vector(
        WideInput.ints("id", Array(1, 2, 3, 4, 5, 6)),
        WideInput.strings("tag", Array("a", "b", "c", "d", "e", "f")),
      ),
      2,
    )
    val repartitioned = source.repartition(3)
    val coalesced = repartitioned.coalesce(1)
    show("source", source)
    show("repartition(3)", repartitioned)
    show("repartition(3).coalesce(1)", coalesced)

  private def show(name: String, rows: DistCollection[WideRow]): Unit =
    val batches = rows.collectColumns()
    val collected = rows.collect().toVector.map(render).mkString(", ")
    println(
      s"$name partitions=${batches.length} sizes=${batches.map(_.length).mkString(",")} rows=[$collected]",
    )

  private def render(row: WideRow): String =
    row.cells.map {
      case Cell.Int32(value) => value.toString
      case Cell.Int64(value) => value.toString
      case Cell.Float64(value) => value.toString
      case Cell.Float32(value) => value.toString
      case Cell.Bool(value) => value.toString
      case Cell.Utf8(value) => value
      case Cell.Date(days) => s"date:$days"
      case Cell.Timestamp(micros) => s"timestamp:$micros"
      case Cell.Decimal(_, _, value) => value.toString
      case Cell.Null => "null"
    }.mkString(":")
```

Actual output:

```text
source partitions=2 sizes=3,3 rows=[1:a, 2:b, 3:c, 4:d, 5:e, 6:f]
repartition(3) partitions=3 sizes=1,3,2 rows=[6:f, 1:a, 4:d, 5:e, 2:b, 3:c]
repartition(3).coalesce(1) partitions=1 sizes=6 rows=[6:f, 1:a, 4:d, 5:e, 2:b, 3:c]
```
