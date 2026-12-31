# Dataset API reference

The programmatic `Dataset[A]` API for JVM hosts: the factories that build one, the
transformations that compose one, and the actions and introspection that run one.
Every claim cites the code on `origin/main`; docs only, this document adds no API.
Citations without a module prefix are relative to
`modules/scarlet-api/src/main/scala/com/ewoodbury/scarlet/api/`.
`Row`, `ColumnField`, `ColumnKind`, `Cell`, `ColumnarBatch`, `ColumnarCursor`, and
`ExecutionMetrics` are in `modules/scarlet-core/src/main/scala/com/ewoodbury/scarlet/core/`.
The SQL surface is `docs/SQL-REFERENCE.md`; engines are `docs/ENGINE-LIFECYCLE.md`.

## The collection

`Dataset[A]` is a lazy, immutable plan: `final class Dataset[A] private (private val plan: Plan[A])`
(`Dataset.scala:24-27`). Transformations build up the plan and execute nothing; execution is
deferred until an action runs. The class mixes in three traits: sorts (`DatasetSorts`),
joins (`DatasetJoins`), and actions (`DatasetActions`) (`Dataset.scala:24-27`).
Creating a collection through any factory below also runs nothing. There is no
`numPartitions` argument: each public factory builds one partition, the same default the
readers use (`Dataset.scala:223-308` doc comments).

## Factories

The companion object is the source surface (`Dataset.scala:206-309`); each method
delegates to `DatasetSource` or `DatasetPlans`, which copy the caller's arrays and do
not retain them.

| Factory | What it builds | Source |
| --- | --- | --- |
| `from(data: Iterable[A])` | One partition over `data`, in input order; empty input is one empty partition | `Dataset.scala:223-226` |
| `ofInts(values: Array[Int])` | One partition copied from an `Int` array | `Dataset.scala:230-233` |
| `ofLongs(values: Array[Long])` | One partition copied from a `Long` array | `Dataset.scala:237-240` |
| `ofBools(values: Array[Boolean])` | One partition copied from a `Boolean` array | `Dataset.scala:244-247` |
| `ofStrings(values: Array[String])` | One partition copied from a `String` array; the source descriptor is `Strings` even for an empty array, while `from` on an `Iterable[String]` stays `Unknown` | `Dataset.scala:252-256` |
| `ofDoubles(values: Array[Double])` | One partition copied from a `Double` array | `Dataset.scala:259-262` |
| `ofFloats(values: Array[Float])` | One partition copied from a `Float` array | `Dataset.scala:266-269` |
| `ofIntPairs(keys, values)` | `(Int, Int)` pairs; the two arrays must have the same length | `Dataset.scala:273-276` |
| `ofLongPairs(keys, values)` | `(Long, Long)` pairs | `Dataset.scala:307-309` |
| `fromRecords[A <: Product](values)` | A table of case-class values; columns are the fields of `A`, in declaration order, including when `values` is empty; `Option` fields are nullable | `Dataset.scala:282-288` |
| `fromColumns(columns: Vector[Column])` | A `Dataset[Row]` built from copying `Column` factories, in one partition. `Column` factories: `int32`, `nullableInt32`, `int64`, `nullableInt64`, `float64`, `nullableFloat64`, `float32`, `nullableFloat32`, `bool`, `nullableBool`, `utf8`, `nullableUtf8`, `decimal`, `nullableDecimal`, `date`, `nullableDate`, `timestamp`, `nullableTimestamp` (`Column.scala`) | `Dataset.scala:292-295` |
| `fromSource(source: TableSource)` | A lazy scan of `source`; rows are read when an action runs, not when the collection is built | `Dataset.scala:300-303` |

## Transformations

All of these are lazy:

| Method | What it does | Source |
| --- | --- | --- |
| `map(f)` | Lazy map | `Dataset.scala:50-52` |
| `filter(p)` | Lazy predicate filter | `Dataset.scala:60-62` |
| `flatMap(f: A => IterableOnce[B])` | Lazy one-to-many | `Dataset.scala:156-158` |
| `distinct()` | One copy of each element | `Dataset.scala:163-165` |
| `union(other)` | The elements of two collections | `Dataset.scala:170-172` |
| `intersect(other, all = false)` | Left rows that also appear in `other` | `Dataset.scala:178-180` |
| `except(other, all = false)` | Left rows that do not appear in `other` | `Dataset.scala:186-188` |
| `reduceByKey(op)` | Reduces `(K, V)` values by key; `op` must be associative and commutative because Scarlet may combine values within a partition before the shuffle and again after | `Dataset.scala:197-200` |
| `sortBy(keyFunc)(using Ordering[B])` | Sorts by the key function | `DatasetSorts.scala:16-18` |

## Joins

Key-value joins (`DatasetJoins.scala`), all lazy, on `(K, V)` collections:

| Method | What it does | Source |
| --- | --- | --- |
| `join(other)` | Inner join; a null key is dropped on both sides and does not match | `DatasetJoins.scala:17-20` |
| `leftOuterJoin(other)` | Absent right keys emit the left row once with `None` | `DatasetJoins.scala:38-41` |
| `rightOuterJoin(other)` | Mirrored: an absent left key emits the right row once with `None` | `DatasetJoins.scala:59-62` |
| `fullOuterJoin(other)` | Left-only keys emit `(Some, None)`, right-only keys `(None, Some)` | `DatasetJoins.scala:82-85` |

## Tables

`Dataset.fromColumns` builds a `Dataset[Row]` from `Column` factories. A `Row` is
`final case class Row(fields: Vector[ColumnField], cells: Vector[Cell])`
(`WideSchema.scala:68`). Tables built this way, or read by the `scarlet-io` and
`scarlet-parquet` readers, are queried with `Sql.run` (see `docs/SQL-REFERENCE.md`);
the column-level operators (`filterColumn`, `groupColumns`, `windowColumns`, and
their kin) live in the `private[scarlet]` `DatasetPlans` extension and are not
public API. A generic `map` or `filter` on a `Dataset[Row]` loses the column
schema.

## Actions and introspection

`DatasetActions` holds the actions:

| Action | What it does | Source |
| --- | --- | --- |
| `collect()` | Runs the plan, returns the results as one local `Iterable` | `DatasetActions.scala:33-35` |
| `collect(options: QueryOptions)` | Like `collect`, under per-query options for this action only | `DatasetActions.scala:41-43` |
| `collectColumns()(using A =:= Row)` | One public `ColumnarBatch` per result partition | `DatasetActions.scala:50-52` |
| `collectColumns(options)` | Like `collectColumns`, under per-query options; explicit options override options retained from SQL | `DatasetActions.scala:57-59` |
| `openColumns()(using A =:= Row)` | A closeable `ColumnarCursor` over the batches; the query runs at the call | `DatasetActions.scala:66-68` |
| `openColumns(options)` | Like `openColumns`, under per-query options | `DatasetActions.scala:73-75` |
| `count()` | The element count | `DatasetActions.scala:87-89` |
| `count(options)` | Like `count`, under per-query options | `DatasetActions.scala:91-93` |
| `explain()` | Introspection: the stable plan description and the path the planner chooses; executes nothing | `DatasetActions.scala:100-102` |
| `collectMeasured()` | The rows plus the metrics of the run that produced them (`Measured[Iterable[A]]`) | `DatasetActions.scala:108-110` |
| `countMeasured()` | The count plus the run's metrics (`Measured[Long]`) | `DatasetActions.scala:115-117` |
| `sum` | Sums an `Int` or `Long` collection as a `Long`, a `Double` as a `Double`, a `Float` as a `Float`; empty input is zero | `DatasetActions.scala:124-126` |
| `take(n)` / `take(n, options)` | The first `n` elements | `DatasetActions.scala:144-150` |
| `first()` | The first element; empty fails with `NoSuchElementException` | `DatasetActions.scala:154-156` |
| `reduce(op)` | Reduces with an associative operator; empty fails | `DatasetActions.scala:161-163` |

The options-taking actions are `collect`, `collectColumns`, `openColumns`, `count`,
and `take`; `explain`, `collectMeasured`, and `countMeasured` have no options
overload on the collection. An engine takes the same actions under its own conf
and runtime — `docs/ENGINE-LIFECYCLE.md` covers the engine overloads.

**Retained options.** A collection returned by `Sql.run` with options retains them on
its plan; the no-options actions above run under the retained options unless the
action is given its own, which override (`DatasetActions.scala:22-28`;
`docs/SQL-REFERENCE.md` covers retention). `explain` runs nothing, so options never
change it.

## Examples

Short examples using only the public APIs on `origin/main`, in the style of the
`externaluser` suites.

### A typed key-value pipeline

```scala
import com.ewoodbury.scarlet.api.Dataset

object DatasetKeyValueExample:
  def main(args: Array[String]): Unit =
    val payroll = Dataset.ofIntPairs(
      Array(1, 1, 2, 2, 3),
      Array(10, 20, 30, 40, 50),
    )
    val totals = payroll.reduceByKey(_ + _)
    val rows = totals.collect().toSeq.sortBy(_._1)
    rows.foreach { case (dept, total) =>
      println(s"dept $dept: total $total")
    }
```

### A table pipeline with explain and collectMeasured

```scala
import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.Row

object DatasetTableExample:
  def main(args: Array[String]): Unit =
    val orders: Dataset[Row] = Dataset.fromColumns(
      Vector(
        Column.utf8("customer", Array("a", "b", "a", "b", "a")),
        Column.int64("amount", Array(10L, 20L, 30L, 40L, 50L)),
      ),
    )
    // explain() executes nothing; it names the plan and the path the planner chooses.
    val plan = orders.explain()
    println(plan.linesIterator.filter(line => line.startsWith("path:")).mkString)
    // collectMeasured() runs the action and returns the rows plus the run's metrics.
    val measured = orders.collectMeasured()
    println(s"rows: ${measured.result.size}")
```
