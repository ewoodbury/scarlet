# DistCollection API reference

The programmatic `DistCollection[A]` API for JVM hosts: the factories that build one, the typed,
key-value, and wide-row transformations that compose one, and the actions and introspection that
run one. Every claim cites the code on `origin/main`; docs only, this document adds no API.
Citations without a module prefix are relative to
`modules/scarlet-api/src/main/scala/com/ewoodbury/scarlet/api/`; `Measure`, `ColumnCompare`,
`ColumnLiteral`, `ColumnExpr`, `SortKey`, `WindowCall`, `WindowFrame`, `WideInput`, `WideColumns`,
`WideRow`, `WideAggregate`, `WideSchema`, `GroupShape`, `Cell`, `Measured`, and `ExecutionMetrics`
are in `modules/scarlet-core/src/main/scala/com/ewoodbury/scarlet/core/`. The SQL surface is
`docs/SQL-REFERENCE.md`; wide columns and batches are `docs/COLUMNAR-BATCHES.md`; engines are
`docs/ENGINE-LIFECYCLE.md`.

## The collection

`DistCollection[A]` is a lazy, immutable plan: `final case class DistCollection[A](plan: Plan[A])`
(`DistCollection.scala:5-17`). Transformations build up the plan and execute nothing; execution is
deferred until an action runs (`DistCollection.scala:5-7`). The `plan` field is public
(`DistCollection.scala:17`). The class mixes in
three traits: sorts (`DistCollectionSorts`), joins (`DistCollectionJoins`), and actions
(`DistCollectionActions`) (`DistCollection.scala:17-20`). Creating a collection through any
factory below also runs nothing.

## Factories

The companion object is the source surface (`DistCollection.scala:522-658`); each method delegates
to `DistCollectionSource`, which splits the input into exactly `numPartitions` contiguous ranges:
the first `length % numPartitions` ranges receive one extra index (`DistCollectionSource.scala:101-120`).
Every factory requires a positive partition count (`DistCollectionSource.scala:12`, `:112`).

| Factory | What it builds | Source |
| --- | --- | --- |
| `apply(data: Iterable[A], numPartitions)` | One collection over `data`; input order is preserved within each partition, earlier records land in earlier partitions, and an empty input produces exactly `numPartitions` empty partitions | `DistCollection.scala:550-564` |
| `ofInts(values, numPartitions)` | Each partition is an `IntArrays` copy of its range; the caller's array is not retained and the partition array is not publicly mutable | `DistCollection.scala:566-572` |
| `ofLongs(values, numPartitions)` | Like `ofInts` over `LongArrays` | `DistCollection.scala:574-580` |
| `ofBools(values, numPartitions)` | Like `ofInts` over `BoolArrays` | `DistCollection.scala:582-588` |
| `ofStrings(values, numPartitions)` | Like `ofInts` over `StringArrays`; the source descriptor is `Strings` even for an empty array, while `apply` on an `Iterable[String]` stays `Unknown` | `DistCollection.scala:590-599` |
| `ofDoubles(values, numPartitions)` | Like `ofInts` over `DoubleArrays` | `DistCollection.scala:601-607` |
| `ofFloats(values, numPartitions)` | Like `ofInts` over `FloatArrays` | `DistCollection.scala:609-615` |
| `ofIntPairs(keys, values, numPartitions)` | `(Int, Int)` pairs; the two arrays must have the same length (`DistCollectionSource.scala:74`); each partition is an `IntPairArrays` copy that does not expose the arrays | `DistCollection.scala:617-627` |
| `ofLongPairs(keys, values, numPartitions)` | Like `ofIntPairs` over `LongPairArrays` (`DistCollectionSource.scala:96`) | `DistCollection.scala:646-656` |
| `ofColumns(inputs: Vector[WideInput], numPartitions)` | Wide-row ingest: each partition is a `WideColumns` slice of the same schema, including an empty slice; the caller's arrays are copied by `WideInput` and not retained. `WideInput.dates`, `nullableDates`, `timestamps`, and `nullableTimestamps` build date and timestamp columns (`WideColumns.scala:254-272`). `docs/COLUMNAR-BATCHES.md` covers `WideInput` builders and ownership | `DistCollection.scala:629-636` |

The primitive factories carry a `Plan.SourceDescriptor` (`Ints`, `Longs`, `Bools`, `Strings`,
`Doubles`, `Float32s`, `Pairs`, `LongPairs`, `Columns`) that tells the columnar planner what the
source is (`DistCollectionSource.scala:22`, `:30`, `:38`, `:46`, `:54`, `:62`, `:75`, `:84`,
`:97`); `apply` stays `Unknown` (`DistCollectionSource.scala:14`).

## Typed transformations

All of these are lazy (`DistCollection.scala`):

| Method | What it does | Source |
| --- | --- | --- |
| `map(f)(using ElemKind[A], ElemKind[B])` | Lazy map; a fused chain where the `ElemChain` recognizes it, else a `Plan.MapOp` | `:27-32` |
| `filter(p)` | Lazy predicate filter | `:34-39` |
| `flatMap(f: A => IterableOnce[B])` | Lazy one-to-many | `:241-245` |
| `mapPartitions(f: Iterator[A] => Iterator[B])` | Lazy iterator-in/iterator-out per partition | `:248-253` |
| `distinct()` | One copy of each element; a value in two partitions is kept once | `:256-260` |
| `union(other)` | The elements of two collections | `:263-267` |
| `intersect(other, all = false)` | Left rows that also appear in `other`; distinct keeps the first copy, `all` keeps one per matching pair; a null cell compares equal | `:270-275` |
| `except(other, all = false)` | Left rows that do not appear in `other`; `all` subtracts multiplicities | `:278-283` |
| `repartition(numPartitions)` | Rebalances across exactly `numPartitions` partitions (shuffle) | `:304-308` |
| `coalesce(numPartitions)` | Coalesces into `numPartitions` partitions (currently a shuffle) | `:311-315` |
| `sortBy(keyFunc)(using Ordering[B])` | Sorts by the key function (shuffle); the generic form stays an opaque `Plan.SortByOp` on the row path | `DistCollectionSorts.scala:40-46` |
| `filterStringIn(values*)` | Filters `String` collections contained in a literal list; one to eight non-null strings compare as dictionary codes in the columnar planner | `DistCollection.scala:227-236` |

The specialized sorts run columnar where the shape allows: `sortByIntKey`, `sortByIntValueDesc`,
`sortByLongKey`, `sortByStringKey`, `sortByLongValueDesc`, `sortByStringValueDesc`,
`sortByIntLongKey`, `sortByIntLongValueDesc` (`DistCollectionSorts.scala:64-162`); a scan of int
pairs lowers to a columnar rank split, and a null input key orders as zero (`:48-62`).

## Key-value operations

These need `A =:= (K, V)` evidence and work on `(K, V)` collections:

| Method | What it does | Source |
| --- | --- | --- |
| `keys` / `values` | Extract the keys or the values | `:327-331`, `:334-338` |
| `mapValues(f: V => B)` | Maps the values | `:341-345` |
| `flatMapValues(f: V => IterableOnce[B])` | Maps the values one-to-many | `:412-419` |
| `mapIntKey(f: Int => Int)` | Maps the key of an `(Int, Int)` pair; a null key stays null and `f` is not called | `:348-355` |
| `filterKeys(p)` / `filterValues(p)` | Filters by the key or the value | `:358-362`, `:365-372` |
| `partitionBy(numPartitions)` | Partitions by key with the runtime's configured partitioner | `:318-325` |
| `groupByKey` | Groups values by key (shuffle); a null key is dropped and does not form a group | `:423-429` |
| `countByKey` | One `(key, count)` per distinct key; a null key is dropped, a null value is counted; the `Int` count wraps | `:431-438` |
| `reduceByKey(op)` | Reduces values by key (shuffle); `op` must be associative and commutative because Scarlet may combine values within a partition before the shuffle and again after; a null key is dropped | `:507-517` |
| `countSumByKey` | `(key, count, sum)` over `(Int, Int)`; a null value is counted and not added; the count wraps, the sum is a `Long` | `:440-449` |
| `countSumByLongKey` / `countSumByStringKey` / `countSumByIntLongKey` | The same over `(Long, Long)`, `(String, Int)`, `(Int, Long)`; an empty string is a present key | `:473-482`, `:484-494`, `:496-505` |
| `minByKey` / `maxByKey` | The min or max `(Int, Int)` value by key; a null value is skipped and a key whose values are all null emits no row | `:451-460`, `:462-471` |
| `filterJoinKey(p)` / `filterJoinLeft(p)` / `filterJoinRight(p)` | Filters an int inner-join result `(Int, (Int, Int))` by key, left value, or right value without constructing a row tuple; columnar on an int inner join, row path on an outer join | `:374-383`, `:385-389`, `:391-395` |

There is no `aggregateByKey`; the shuffle aggregates above are the surface.

### Joins

Key-value joins (`DistCollectionJoins.scala`), all lazy; each row states the shuffle and
null-key behavior:

| Method | What it does | Source |
| --- | --- | --- |
| `join(other)` | Inner join; a null key is dropped on both sides and does not match, for every strategy | `:74-84` |
| `leftOuterJoin(other)` | Absent right keys emit the left row once with `None`; a left null is kept with `None`, a right null matches nothing | `:86-100` |
| `rightOuterJoin(other)` | Mirrored: an absent left key emits the right row once with `None` | `:102-116` |
| `fullOuterJoin(other)` | Left-only keys emit `(Some, None)`, right-only keys `(None, Some)` | `:118-134` |
| `shuffleHashJoin(other)` | Inner join pinned to shuffle-hash | `:136-151` |
| `sortMergeJoin(other)` | Inner join pinned to sort-merge | `:153-168` |
| `broadcastJoin(other)` | Inner join pinning `other` as the broadcast build | `:170-185` |
| `cogroup(other)` | Groups both sides by key; a null key is dropped on either side | `:245-253` |
| `sumJoinLeft` / `sumJoinRight` | Sums one slot of an int join result `(Int, (Int, Int))` as a `Long`, grouped by the join key | `:188-205` |

## Wide-row operators

These need `A =:= WideRow` evidence on a `DistCollection[WideRow]` (built with `ofColumns` or by
SQL):

| Method | What it does | Source |
| --- | --- | --- |
| `filterColumn(ordinal, compare: ColumnCompare)` | Filters one column against a constant. A null is dropped, except the absence compare, which keeps it. A compare outside the closed set stays on the row path. A date or a timestamp compares with equality and the inequalities, and with equality against a date or timestamp list (`WideSchema.scala:132-136`, `:247-250`). Inequality with false on a non-bool column is the absence compare (`WideSchema.scala:137`, `:140-147`) | `DistCollection.scala:41-50` |
| `projectColumns(spec: Vector[(Int, String)])` | Drops, reorders, or renames columns; `spec` is output order (source ordinal, output name); computes nothing | `DistCollection.scala:52-63` |
| `compute(expr: ColumnExpr, name)` | Appends one computed column; arithmetic widens double, float, long, int; decimal add/subtract/multiply stays exact; a null input yields null; the input columns must be known | `DistCollection.scala:65-84` |
| `groupColumns(key, measure)` | Groups by one int, long, string, date, or timestamp column (`WideAggregate.scala:87-92`). An int, long, float, or double measure emits count, sum, min, and max. A string, date, or timestamp measure emits count, min, and max, and has no sum (`WideAggregate.scala:94-133`). A null key is dropped (`WideAggregate.scala:11-12`). One pass, no value lists (`DistCollection.scala:89-90`). A decimal key is not this form | `DistCollection.scala:92-93` |
| `groupColumns(keys, measures: Vector[Measure])` | Groups by each key and emits the count, then one column per `Measure` (`Sum`, `Min`, `Max`, `Distinct`, `Present`, `Measure.scala:11-16`) in list order. A key of this form may also be decimal (`GroupShape.scala:161-166`). A date or timestamp is not summed (`GroupShape.scala:167-172`) | `DistCollection.scala:95-103` |
| `groupColumns(key, key2, measure)` | Groups by two columns of those same kinds (`WideAggregate.scala:87-92`); same aggregate and null rules (`WideAggregate.scala:94-133`). Equal ordinals are refused (`GroupPlan.scala:16-18`) | `DistCollection.scala:111-114` |
| `groupDistinct(key, measure, distinct)` | Appends an exact distinct count (one and two-key forms). The distinct column is an int, a long, a string, a date, or a timestamp (`WideAggregate.scala:68-73`) | `DistCollection.scala:133-143`, `DistCollection.scala:145-154` |
| `groupStringMin(key, measure, textMin)` | Appends the min of one other string (optionally plus a distinct count) | `DistCollection.scala:156-162`, `DistCollection.scala:164-176` |
| `groupSum(key, measure, sum2, distinct)` | Appends the sum of one other int or long; an average is that sum divided by the count | `DistCollection.scala:178-184` |
| `limitColumns(count)` / `limitColumns(count, skip)` | Keeps the first `count` rows (dropping `skip` first) in the child order; not `take`; a negative count or skip is refused | `DistCollection.scala:186-199` |
| `windowColumns(partitions, keys, calls)` | Appends window columns: partition keys, then order keys, then the frame (optional `WindowFrame` overload) | `DistCollection.scala:286-302` |
| `sortColumn(ordinal, descending, second)` | Sorts a wide column, then an optional second key. Each key is an int, a long, a string, a date, or a timestamp. Another kind, or an ordinal outside the width, is refused | `DistCollectionSorts.scala:11-38` |

Wide joins (`DistCollectionJoins.scala:16-57`): `joinColumns(right, leftKey, rightKey)` (inner),
`hashJoinColumns` (inner hash, right side builds), `broadcastJoinColumns` (right side broadcast),
and the left-outer forms `leftJoinColumns` (auto broadcast at or under the threshold),
`hashLeftJoinColumns`, `broadcastLeftJoinColumns`; a null key is dropped.

These look like transformations but are **actions** — they execute when called:
`countDistinctColumn(ordinal)` (exact distinct count of an int, long, string, date, or timestamp
column; the match is `DistCollection.scala:126-127`; a null is skipped, an empty string counts, and
empty input or an all-null column returns zero; this does not spill; another kind throws
`distinct of <kind> is not supported`; `DistCollection.scala:116-131`),
`sumLongColumn(ordinal)` (the total wraps; `DistCollection.scala:201-206`), and `minIntColumn`,
`maxIntColumn`, `minLongColumn`, `maxLongColumn` (an empty or all-null column returns zero;
`DistCollection.scala:208-225`).

## Actions and introspection

`DistCollectionActions` holds the actions (`DistCollectionActions.scala`):

| Action | What it does | Source |
| --- | --- | --- |
| `collect()` | Runs the plan, returns the results as one local `Iterable` | `:24-29` |
| `collect(options: QueryOptions)` | Like `collect`, under per-query options for this action only | `:31-37` |
| `collectColumns()` | One public `ColumnarBatch` per result partition; `docs/COLUMNAR-BATCHES.md` covers the batch | `:39-46` |
| `collectColumns(options)` | Like `collectColumns`, under per-query options; explicit options override options retained from SQL | `:48-53` |
| `openColumns()` | A closeable `ColumnarCursor` over the batches; the query runs at the call | `:55-62` |
| `openColumns(options)` | Like `openColumns`, under per-query options | `:64-69` |
| `count()` | The element count; a columnar plan counts column lengths and builds no `Seq` | `:78-83` |
| `count(options)` | Like `count`, under per-query options | `:85-87` |
| `explain()` | Introspection: the stable plan description and the path the planner chooses; executes nothing | `:89-96` |
| `collectMeasured()` | The rows plus the metrics of the run that produced them (`Measured[Iterable[A]]`) | `:98-104` |
| `countMeasured()` | The count plus the run's metrics (`Measured[Long]`) | `:106-111` |
| `sum[R](using SumOf[A, R])` | Sums an `Int` or `Long` collection as a `Long`, a `Double` as a `Double`, a `Float` as a `Float` (`DistCollection.scala:524-542`); empty input is zero; an `Int` sum does not wrap (`DistCollectionActions.scala:114-116`) | `:113-119` |
| `groupedSum` | Sums `(Int, Int)` values by key as one `Long` | `:121-132` |
| `take(n)` | The first `n` elements | `:134-138` |
| `first()` | The first element; empty fails with `NoSuchElementException` | `:140-145` |
| `reduce(op)` | Reduces with an associative operator; empty fails | `:146-151` |
| `fold(initial)(op)` | Folds from `initial` | `:153-157` |
| `aggregate(zero)(seqOp, combOp)` | Per-partition `seqOp` from `zero`, combined with `combOp`; empty returns `zero` | `:159-172` |
| `foreach(f)` | Runs `f` over the collected rows | `:174-178` |

The options-taking actions are `collect`, `collectColumns`, `count`, and `openColumns`
(`:31-37`, `:48-53`, `:85-87`, `:64-69`); `explain`, `collectMeasured`, and
`countMeasured` have no options overload on the collection. An engine takes the same actions under
its own conf and runtime — `docs/ENGINE-LIFECYCLE.md` covers the engine overloads.

**Retained options.** A collection returned by `Sql.run` with options retains them on its plan;
the no-options actions above run under the retained options unless the action is given its own,
which override (`:13-20`; `docs/SQL-REFERENCE.md` covers retention). `explain` runs nothing, so
options never change it (`:89-96`).

## Examples

Short examples using only the public APIs on `origin/main`, in the style of the `externaluser`
suites. Both compile and run against the built modules (Scala 3.10.1, Homebrew JDK 17).

### A typed key-value pipeline

```scala
import com.ewoodbury.scarlet.api.DistCollection

object DistCollectionKeyValueExample:
  def main(args: Array[String]): Unit =
    // (department, salary) pairs over two partitions.
    val payroll = DistCollection.ofIntPairs(
      Array(1, 1, 2, 2, 3),
      Array(10, 20, 30, 40, 50),
      2,
    )
    // reduceByKey and countByKey each shuffle once; join matches on the key.
    val totals = payroll.reduceByKey(_ + _)
    val counts = payroll.countByKey
    val joined = totals.join(counts) // (Int, (Int, Int)): dept -> (salary, heads)
    val rows = joined.collect().toSeq.sortBy(_._1)
    rows.foreach { case (dept, (salary, heads)) =>
      println(s"dept $dept: total $salary, $heads employees, avg ${salary / heads}")
    }
```

### A wide-row pipeline with explain and collectMeasured

```scala
import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.{ColumnCompare, ColumnLiteral, CompareOp, WideInput}

object DistCollectionWideExample:
  def main(args: Array[String]): Unit =
    val orders = DistCollection.ofColumns(
      Vector(
        WideInput.strings("customer", Array("a", "b", "a", "b", "a")),
        WideInput.longs("amount", Array(10L, 20L, 30L, 40L, 50L)),
      ),
      2,
    )
    val big = orders.filterColumn(1, ColumnCompare(CompareOp.Gt, ColumnLiteral.Int64(20)))
    val grouped = big.groupColumns(0, 1) // count, sum, min, max per customer
    // explain() executes nothing; it names the plan and the path the planner chooses.
    val plan = grouped.explain()
    println(plan.linesIterator.filter(line => line.startsWith("path:")).mkString)
    // collectMeasured() runs the action and returns the rows plus the run's metrics.
    val measured = grouped.collectMeasured()
    println(s"groups: ${measured.result.size}, columnar: ${measured.metrics.columnarPath}")
```
