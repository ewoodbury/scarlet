# DistCollection API reference

The programmatic `DistCollection[A]` API for JVM hosts: the factories that build one, the typed,
key-value, and wide-row transformations that compose one, and the actions and introspection that
run one. Every claim cites the code on `origin/main`; docs only, this document adds no API.
Citations without a module prefix are relative to
`modules/scarlet-api/src/main/scala/com/ewoodbury/scarlet/api/`; `Measure`, `ColumnCompare`,
`ColumnLiteral`, `ColumnExpr`, `SortKey`, `WindowCall`, `WindowFrame`, `WideInput`, `WideRow`,
`Cell`, `Measured`, and `ExecutionMetrics` are in
`modules/scarlet-core/src/main/scala/com/ewoodbury/scarlet/core/`. The SQL surface is
`docs/SQL-REFERENCE.md`; wide columns and batches are `docs/COLUMNAR-BATCHES.md`; engines are
`docs/ENGINE-LIFECYCLE.md`.

## The collection

`DistCollection[A]` is a lazy, immutable plan: `final case class DistCollection[A](plan: Plan[A])`
(`DistCollection.scala:5-17`). Transformations build up the plan and execute nothing; execution is
deferred until an action runs (`DistCollection.scala:5-7`, `:27-29`). The `plan` field is public
(`DistCollection.scala:17`). The class mixes in
three traits: sorts (`DistCollectionSorts`), joins (`DistCollectionJoins`), and actions
(`DistCollectionActions`) (`DistCollection.scala:17-20`). Creating a collection through any
factory below also runs nothing.

## Factories

The companion object is the source surface (`DistCollection.scala:520-648`); each method delegates
to `DistCollectionSource`, which splits the input into exactly `numPartitions` contiguous ranges:
the first `length % numPartitions` ranges receive one extra index (`DistCollectionSource.scala:101-120`).
Every factory requires a positive partition count (`DistCollectionSource.scala:12`, `:112`).

| Factory | What it builds | Source |
| --- | --- | --- |
| `apply(data: Iterable[A], numPartitions)` | One collection over `data`; input order is preserved within each partition, earlier records land in earlier partitions, and an empty input produces exactly `numPartitions` empty partitions | `DistCollection.scala:548-562` |
| `ofInts(values, numPartitions)` | Each partition is an `IntArrays` copy of its range; the caller's array is not retained and the partition array is not publicly mutable | `DistCollection.scala:564-570` |
| `ofLongs(values, numPartitions)` | Like `ofInts` over `LongArrays` | `DistCollection.scala:572-578` |
| `ofBools(values, numPartitions)` | Like `ofInts` over `BoolArrays` | `DistCollection.scala:580-586` |
| `ofStrings(values, numPartitions)` | Like `ofInts` over `StringArrays`; the source descriptor is `Strings` even for an empty array, while `apply` on an `Iterable[String]` stays `Unknown` | `DistCollection.scala:588-597` |
| `ofDoubles(values, numPartitions)` | Like `ofInts` over `DoubleArrays` | `DistCollection.scala:599-605` |
| `ofFloats(values, numPartitions)` | Like `ofInts` over `FloatArrays` | `DistCollection.scala:607-613` |
| `ofIntPairs(keys, values, numPartitions)` | `(Int, Int)` pairs; the two arrays must have the same length (`DistCollectionSource.scala:74`); each partition is an `IntPairArrays` copy that does not expose the arrays | `DistCollection.scala:615-625` |
| `ofLongPairs(keys, values, numPartitions)` | Like `ofIntPairs` over `LongPairArrays` (`DistCollectionSource.scala:96`) | `DistCollection.scala:636-646` |
| `ofColumns(inputs: Vector[WideInput], numPartitions)` | Wide-row ingest: each partition is a `WideColumns` slice of the same schema, including an empty slice; the caller's arrays are copied by `WideInput` and not retained. `docs/COLUMNAR-BATCHES.md` covers `WideInput` builders and ownership | `DistCollection.scala:627-634` |

The primitive factories carry a `Plan.SourceDescriptor` (`Ints`, `Longs`, `Bools`, `Strings`,
`Doubles`, `Float32s`, `Pairs`, `LongPairs`, `Columns`) that tells the columnar planner what the
source is (`DistCollectionSource.scala:14`, `:22`, `:31`, `:38`, `:46`, `:54`, `:62`, `:75`, `:84`,
`:97`); `apply` stays `Unknown` (`DistCollectionSource.scala:14`).

## Typed transformations

All of these are lazy (`DistCollection.scala`):

| Method | What it does | Source |
| --- | --- | --- |
| `map(f)(using ElemKind[A], ElemKind[B])` | Lazy map; a fused chain where the `ElemChain` recognizes it, else a `Plan.MapOp` | `:27-32` |
| `filter(p)` | Lazy predicate filter | `:34-39` |
| `flatMap(f: A => IterableOnce[B])` | Lazy one-to-many | `:239-244` |
| `mapPartitions(f: Iterator[A] => Iterator[B])` | Lazy iterator-in/iterator-out per partition | `:246-252` |
| `distinct()` | One copy of each element; a value in two partitions is kept once | `:254-259` |
| `union(other)` | The elements of two collections | `:261-266` |
| `intersect(other, all = false)` | Left rows that also appear in `other`; distinct keeps the first copy, `all` keeps one per matching pair; a null cell compares equal | `:268-274` |
| `except(other, all = false)` | Left rows that do not appear in `other`; `all` subtracts multiplicities | `:276-282` |
| `repartition(numPartitions)` | Rebalances across exactly `numPartitions` partitions (shuffle) | `:302-307` |
| `coalesce(numPartitions)` | Coalesces into `numPartitions` partitions (currently a shuffle) | `:309-314` |
| `sortBy(keyFunc)(using Ordering[B])` | Sorts by the key function (shuffle); the generic form stays an opaque `Plan.SortByOp` on the row path | `DistCollectionSorts.scala:36-43` |
| `filterStringIn(values*)` | Filters `String` collections contained in a literal list; one to eight non-null strings compare as dictionary codes in the columnar planner | `:225-231` |

The specialized sorts run columnar where the shape allows: `sortByIntKey`, `sortByIntValueDesc`,
`sortByLongKey`, `sortByStringKey`, `sortByLongValueDesc`, `sortByStringValueDesc`,
`sortByIntLongKey`, `sortByIntLongValueDesc` (`DistCollectionSorts.scala:60-157`); a scan of int
pairs lowers to a columnar rank split, and a null input key orders as zero (`:45-59`).

## Key-value operations

These need `A =:= (K, V)` evidence and work on `(K, V)` collections:

| Method | What it does | Source |
| --- | --- | --- |
| `keys` / `values` | Extract the keys or the values | `:325-330`, `:332-337` |
| `mapValues(f: V => B)` | Maps the values | `:339-344` |
| `flatMapValues(f: V => IterableOnce[B])` | Maps the values one-to-many | `:410-417` |
| `mapIntKey(f: Int => Int)` | Maps the key of an `(Int, Int)` pair; a null key stays null and `f` is not called | `:346-354` |
| `filterKeys(p)` / `filterValues(p)` | Filters by the key or the value | `:356-361`, `:363-370` |
| `partitionBy(numPartitions)` | Partitions by key with the runtime's configured partitioner | `:316-321` |
| `groupByKey` | Groups values by key (shuffle); a null key is dropped and does not form a group | `:421-427` |
| `countByKey` | One `(key, count)` per distinct key; a null key is dropped, a null value is counted; the `Int` count wraps | `:429-436` |
| `reduceByKey(op)` | Reduces values by key (shuffle); `op` must be associative and commutative because Scarlet may combine values within a partition before the shuffle and again after; a null key is dropped | `:505-515` |
| `countSumByKey` | `(key, count, sum)` over `(Int, Int)`; a null value is counted and not added; the count wraps, the sum is a `Long` | `:438-447` |
| `countSumByLongKey` / `countSumByStringKey` / `countSumByIntLongKey` | The same over `(Long, Long)`, `(String, Int)`, `(Int, Long)`; an empty string is a present key | `:471-480`, `:482-492`, `:494-503` |
| `minByKey` / `maxByKey` | The min or max `(Int, Int)` value by key; a null value is skipped and a key whose values are all null emits no row | `:449-458`, `:460-469` |
| `filterJoinKey(p)` / `filterJoinLeft(p)` / `filterJoinRight(p)` | Filters an int inner-join result `(Int, (Int, Int))` by key, left value, or right value without constructing a row tuple; columnar on an int inner join, row path on an outer join | `:372-381`, `:383-387`, `:389-393` |

There is no `aggregateByKey`; the shuffle aggregates above are the surface.

### Joins

Key-value joins (`DistCollectionJoins.scala`), all lazy; each row states the shuffle and
null-key behavior:

| Method | What it does | Source |
| --- | --- | --- |
| `join(other)` | Inner join; a null key is dropped on both sides and does not match, for every strategy | `:75-87` |
| `leftOuterJoin(other)` | Absent right keys emit the left row once with `None`; a left null is kept with `None`, a right null matches nothing | `:89-103` |
| `rightOuterJoin(other)` | Mirrored: an absent left key emits the right row once with `None` | `:105-119` |
| `fullOuterJoin(other)` | Left-only keys emit `(Some, None)`, right-only keys `(None, Some)` | `:121-137` |
| `shuffleHashJoin(other)` | Inner join pinned to shuffle-hash | `:139-149` |
| `sortMergeJoin(other)` | Inner join pinned to sort-merge | `:151-166` |
| `broadcastJoin(other)` | Inner join pinning `other` as the broadcast build | `:168-183` |
| `cogroup(other)` | Groups both sides by key; a null key is dropped on either side | `:244-253` |
| `sumJoinLeft` / `sumJoinRight` | Sums one slot of an int join result `(Int, (Int, Int))` as a `Long`, grouped by the join key | `:188-205` |

## Wide-row operators

These need `A =:= WideRow` evidence on a `DistCollection[WideRow]` (built with `ofColumns` or by
SQL):

| Method | What it does | Source |
| --- | --- | --- |
| `filterColumn(ordinal, compare: ColumnCompare)` | Filters one column against a constant; a null is dropped; a compare outside the closed set stays on the row path | `:41-50` |
| `projectColumns(spec: Vector[(Int, String)])` | Drops, reorders, or renames columns; `spec` is output order (source ordinal, output name); computes nothing | `:52-63` |
| `compute(expr: ColumnExpr, name)` | Appends one computed column; arithmetic widens double, float, long, int; decimal add/subtract/multiply stays exact; a null input yields null; the input columns must be known | `:65-84` |
| `groupColumns(key, measure)` | Groups by one int, long, or string column; a numeric measure emits count, sum, min, max; a string measure emits count, min, max; a null key is dropped; one pass, no value lists | `:86-93` |
| `groupColumns(keys, measures: Vector[Measure])` | Groups by each key and emits the count, then one column per `Measure` (`Sum`, `Min`, `Max`, `Distinct`, `Present`, `Measure.scala:11-16`) in list order | `:95-103` |
| `groupColumns(key, key2, measure)` | Groups by two columns; same aggregate and null rules | `:105-114` |
| `groupDistinct(key, measure, distinct)` | Appends an exact distinct count (one and two-key forms) | `:131-141`, `:143-152` |
| `groupStringMin(key, measure, textMin)` | Appends the min of one other string (optionally plus a distinct count) | `:154-160`, `:162-174` |
| `groupSum(key, measure, sum2, distinct)` | Appends the sum of one other int or long; an average is that sum divided by the count | `:176-182` |
| `limitColumns(count)` / `limitColumns(count, skip)` | Keeps the first `count` rows (dropping `skip` first) in the child order; not `take`; a negative count or skip is refused | `:184-197` |
| `windowColumns(partitions, keys, calls)` | Appends window columns: partition keys, then order keys, then the frame (optional `WindowFrame` overload) | `:284-300` |
| `sortColumn(ordinal, descending, second)` | Sorts a wide column; an `Int32`, `Int64`, or `Utf8` column only (`DistCollectionSorts.scala:11-14`, `:27-34`) | — |

Wide joins (`DistCollectionJoins.scala:16-57`): `joinColumns(right, leftKey, rightKey)` (inner),
`hashJoinColumns` (inner hash, right side builds), `broadcastJoinColumns` (right side broadcast),
and the left-outer forms `leftJoinColumns` (auto broadcast at or under the threshold),
`hashLeftJoinColumns`, `broadcastLeftJoinColumns`; a null key is dropped.

These look like transformations but are **actions** — they execute when called:
`countDistinctColumn(ordinal)` (exact distinct count of an int, long, or string column; `:116-129`),
`sumLongColumn(ordinal)` (the total wraps; `:199-204`), and `minIntColumn`, `maxIntColumn`,
`minLongColumn`, `maxLongColumn` (an empty or all-null column returns zero; `:206-223`).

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
| `sum[R](using SumOf[A, R])` | Sums an `Int` or `Long` collection as a `Long`, a `Double` as a `Double`, a `Float` as a `Float`; empty input is zero; an `Int` sum does not wrap (`DistCollection.scala:526-540`) | `:113-119` |
| `groupedSum` | Sums `(Int, Int)` values by key as one `Long` | `:121-132` |
| `take(n)` | The first `n` elements | `:134-138` |
| `first()` | The first element; empty fails with `NoSuchElementException` | `:140-144` |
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
