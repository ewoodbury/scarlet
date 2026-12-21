# Actions and reductions reference

Actions trigger computation; transformations do not. This reference covers the actions mixed into
`DistCollection` from `DistCollectionActions` (`modules/scarlet-api/src/main/scala/com/ewoodbury/
scarlet/api/DistCollectionActions.scala:10-11`, a `private[scarlet]` trait), the empty-input and
wrong-column rules each one follows, and the wide-row scalar actions on `DistCollection` itself.
The one-line table lives in `docs/DISTCOLLECTION-API.md` ("Actions and introspection") and is not
repeated here; batch internals are in `docs/COLUMNAR-BATCHES.md`, metrics in
`docs/QUERY-OPTIONS-AND-METRICS.md`, and the explain string in `docs/EXPLAIN-AND-PLANNING.md`.
Every line cited was verified on scarlet `origin/main` `5e9de9bc`.

## Materializing actions

- **`collect()` / `collect(options)`** (`:24-29`, `:31-37`): runs the plan and returns the results
  as one local `Iterable`. Partitions come back in engine order, concatenated; the factories
  distribute records deterministically — input order within each partition, earlier records in
  earlier partitions (`DistCollection.scala:550-554`, `:566-615`) — so `collect` over a fresh
  collection reads in input order. A sorted plan returns its sort order.
- **`collectColumns()` / `collectColumns(options)`** (`:39-46`, `:48-53`): one public
  `ColumnarBatch` per result partition, requiring `A =:= WideRow`; each batch carries the same
  schema, nulls, and row order as `collect`, and a row-path partition is packed into columns
  without changing its rows (`:71-76`).
- **`openColumns()` / `openColumns(options)`** (`:55-62`, `:64-69`): a closeable
  `ColumnarCursor` (`ColumnarCursor.scala:12`, an `Iterator[ColumnarBatch]` with `AutoCloseable`).
  The query runs when the method is called; the cursor releases its state on `close`, at the end,
  and on error (`ColumnarCursor.scala:43`). Stop early with `try`/`finally` and `close`.
- **`count()` / `count(options)`** (`:78-83`, `:85-87`): the element count as a `Long`. A columnar
  plan counts column lengths and builds no `Seq`.

`aggregate` is the only partition-aware action: it runs through `executePartitions`, which
preserves the engine's partition boundaries (`ExecutionService.scala:14-18`).

## Reductions

- **`sum[R]`** (`:113-119`): sums through `DistCollection.SumOf[A, R]`. The instances
  (`DistCollection.scala:531-542`) are `Int → Long` (does not wrap), `Long → Long` (wraps),
  `Double → Double`, and `Float → Float` (the total stays a `Float`). Empty input returns zero; a
  columnar plan adds the finished column and builds no `Seq`
  (`ExecutionService.scala:25-33`, `:62-70`).
- **`groupedSum`** (`:121-132`): sums `(Int, Int)` values by key as one `Long`. Empty input returns
  zero; a null component drops the row before a fused filter or pair map; the total does not wrap
  at `Int`. A preceding `filter`, `filterKeys`, `filterValues`, or pair `map` runs inside the scan,
  and `reduceByKey` still applies its `(Int, Int) => Int` operator. Grouping: `docs/AGGREGATION.md`.
- **`take(n)`** (`:134-138`): the first `n` elements in collection order; `n <= 0` returns empty
  without running the plan (`DefaultExecutionService.scala:733-734`).
- **`first()`** (`:140-144`): `take(1)`; an empty collection throws
  `NoSuchElementException("Collection is empty")`.
- **`reduce(op)`** (`:146-151`): reduces the collected elements; an empty collection throws the
  same `NoSuchElementException("Collection is empty")`.
- **`fold(initial)(op)`** (`:153-157`): folds from `initial`; an empty collection returns
  `initial` without invoking `op`.
- **`aggregate(zero)(seqOp, combOp)`** (`:159-172`): `seqOp` runs per partition starting from
  `zero`, `combOp` combines the per-partition accumulators. Empty input returns `zero` without
  invoking either function.
- **`foreach(f)`** (`:174-178`): runs `f` over the collected rows.

Empty-input results, probed on the built modules (the example below prints them): `count` 0, `sum`
zero, `take` empty, `fold` the initial value, `aggregate` `zero`, `groupedSum` 0, and `first` and
`reduce` fail with `NoSuchElementException: Collection is empty`.

## Measured and introspection

- **`collectMeasured()`** (`:98-104`): the rows plus the metrics of the run that produced them, as
  `Measured[Iterable[A]]` (`Measured.scala:8`). The run gets its own metrics sink, so concurrent
  measured actions never mix numbers.
- **`countMeasured()`** (`:106-111`): the count plus the run's metrics, `Measured[Long]`;
  `outputRows` is `None` because the action returns a scalar (`ExecutionService.scala:97-101`).
  The metric fields are documented in `docs/QUERY-OPTIONS-AND-METRICS.md`.
- **`explain()`** (`:89-96`): the stable plan description and the path the planner chooses
  (columnar with its physical operator tree, or row fallback with the refusal reason). It executes
  nothing and has no options overload; `docs/EXPLAIN-AND-PLANNING.md` covers reading the string.

## Options and engines

A collection returned by `Sql.run` with per-query options retains them on its plan; the no-options
actions run under them through `withRetainedOptions` (`:13-20`), and an action given its own
options never calls it, so explicit options win (`docs/QUERY-OPTIONS-AND-METRICS.md` "SQL options
retention"). `explain` runs nothing, so options never change it. An engine takes the same actions
under its own conf and runtime: `ScarletEngine` binds them through `scoped`, its explicit
`QueryOptions` overloads are `collect`, `collectColumns`, `count`, and `openColumns`, and the
remaining engine actions delegate to the collection actions, inheriting the retained-options
behavior (`docs/QUERY-OPTIONS-AND-METRICS.md` "ScarletEngine"; `docs/ENGINE-LIFECYCLE.md`).

## Wide-row scalar actions

These live on `DistCollection` itself and require `A =:= WideRow`.

- **`countDistinctColumn(ordinal)`** (`DistCollection.scala:116-131`): the exact distinct count of
  one `Int32`, `Int64`, `Utf8`, `Date`, or `Timestamp` column — DATE and TIMESTAMP joined in 141
  (`:126-127`; the columnar kernel accepts the same five kinds,
  `WideDistinctCount.scala:14-21`). Nulls are skipped, an empty string counts, and empty input or
  an all-null column returns zero. It does not spill. An out-of-range ordinal throws
  `column N outside width W`; any other kind throws `distinct of K is not supported` (`:122-129`).
- **`sumLongColumn(ordinal)`** (`:201-206`): sums one long column; a null slot contributes nothing
  and the total wraps. Empty input returns zero. A column that is not `Int64` throws
  `column N is <cell>, expected a long` (`DefaultExecutionService.scala:497-517`).
- **`minIntColumn` / `maxIntColumn` / `minLongColumn` / `maxLongColumn`** (`:208-225`): the minimum
  or maximum of one `Int32` or `Int64` column. A null slot is skipped; an empty column, or one of
  only nulls, returns zero; a wrong-kind column throws `column N is <cell>, expected an int` (or
  `a long`) (`DefaultExecutionService.scala:519-537`, `:571-610`).

The columnar kernels (`WideSum.scala:6-23`, `WideExtremum.scala:6-42`, `WideDistinctCount.scala`)
return `None` when the plan does not lower or the column carries another kind, so the action reruns
on rows, where the wrong-kind messages above are thrown as `ScarletUserFailure`, an
`IllegalArgumentException` carrying the user marker (`ScarletException.scala:63-66`, `:95`);
`countDistinctColumn`'s checks throw plain `IllegalArgumentException` at the API boundary
(`DistCollection.scala:122-129`). See `docs/ERROR-CONTRACT.md`.

## Example

One program outside `com.ewoodbury.scarlet` runs the materializing actions, the reductions, the
measured and introspection actions, and the wide-row scalar actions, then prints the empty-input
and wrong-column failures. Compiled with the Scala 3.10.1 compiler (Homebrew JDK 17) against
`scarlet-tests/Test/fullClasspath` of `origin/main` `5e9de9bc`; the output is its actual run.

```scala
import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.{QueryOptions, WideInput}

// Documentation example for docs/ACTIONS.md: runs the materializing actions, the reductions,
// the measured and introspection actions, and the wide-row scalar actions, then prints the
// exact empty-input and wrong-column failures. Outside com.ewoodbury.scarlet on purpose.
object ActionsReferenceExample:
  def main(args: Array[String]): Unit =
    // --- Materializing actions ---
    val nums = DistCollection.ofInts(Array(4, 7, 2, 9), 2)
    println(s"collect: ${nums.collect().toSeq}")
    println(s"collect with options: ${nums.collect(QueryOptions.default).toSeq}")
    println(s"count: ${nums.count()}")
    println(s"take(2): ${nums.take(2)}")
    println(s"first: ${nums.first()}")
    val orders = DistCollection.ofColumns(
      Vector(
        WideInput.ints("id", Array(1, 2, 3, 4)),
        WideInput.nullableLongs(
          "amount",
          Array(10L, 0L, 30L, 0L),
          Array(true, false, true, false),
        ),
        WideInput.dates("day", Array(19789, 19789, 19790, 19791)),
      ),
      2,
    )
    println(s"collectColumns batches: ${orders.collectColumns().size}")
    val cursor = orders.openColumns()
    var batchesRead = 0
    while cursor.hasNext do
      val _ = cursor.next()
      batchesRead += 1
    cursor.close()
    println(s"openColumns batches: $batchesRead")

    // --- Reductions ---
    val pairs = DistCollection.ofIntPairs(Array(1, 1, 2, 2), Array(10, 20, 30, 40), 2)
    println(s"sum int: ${nums.sum}")
    println(s"groupedSum: ${pairs.groupedSum}")
    println(s"fold: ${nums.fold(0)(_ + _)}")
    println(s"reduce max: ${nums.reduce(_ max _)}")
    println(s"aggregate: ${nums.aggregate(0L)((acc, v) => acc + v, _ + _)}")
    var visited = 0L
    nums.foreach(_ => visited += 1)
    println(s"foreach visited: $visited")

    // --- Measured and introspection ---
    val measured = orders.countMeasured()
    val m = measured.metrics
    println(s"countMeasured: ${measured.result}, outputRows: ${m.outputRows}, columnarPath: ${m.columnarPath}")
    val path = orders.explain().linesIterator.filter(_.startsWith("path:")).mkString.trim
    println(s"explain: $path")

    // --- Wide-row scalar actions ---
    println(s"sumLongColumn: ${orders.sumLongColumn(1)}")
    println(s"minIntColumn: ${orders.minIntColumn(0)}")
    println(s"maxIntColumn: ${orders.maxIntColumn(0)}")
    println(s"minLongColumn: ${orders.minLongColumn(1)}")
    println(s"maxLongColumn: ${orders.maxLongColumn(1)}")
    println(s"countDistinctColumn day: ${orders.countDistinctColumn(2)}")

    // --- Empty inputs ---
    val emptyInts = DistCollection.ofInts(Array.empty[Int], 1)
    val emptyPairs = DistCollection.ofIntPairs(Array.empty[Int], Array.empty[Int], 1)
    println(s"empty count: ${emptyInts.count()}")
    println(s"empty sum: ${emptyInts.sum}")
    println(s"empty take: ${emptyInts.take(3)}")
    println(s"empty fold: ${emptyInts.fold(100)(_ + _)}")
    println(s"empty aggregate: ${emptyInts.aggregate(7L)((a, b) => a + b, _ + _)}")
    println(s"empty groupedSum: ${emptyPairs.groupedSum}")
    try emptyInts.first()
    catch case e: NoSuchElementException =>
      println(s"empty first: ${e.getClass.getSimpleName}: ${e.getMessage}")
    try emptyInts.reduce(_ + _)
    catch case e: NoSuchElementException =>
      println(s"empty reduce: ${e.getClass.getSimpleName}: ${e.getMessage}")

    // --- All-null columns and refused columns ---
    val allNull = DistCollection.ofColumns(
      Vector(
        WideInput.nullableInts("id", Array(0, 0), Array(false, false)),
        WideInput.nullableLongs("amount", Array(0L, 0L), Array(false, false)),
      ),
      1,
    )
    println(s"all-null sumLongColumn: ${allNull.sumLongColumn(1)}")
    println(s"all-null minIntColumn: ${allNull.minIntColumn(0)}")
    println(s"all-null countDistinctColumn: ${allNull.countDistinctColumn(0)}")
    try orders.sumLongColumn(0)
    catch case e: Exception =>
      println(s"sumLongColumn on int: ${e.getClass.getSimpleName}: ${e.getMessage}")
    try orders.countDistinctColumn(5)
    catch case e: Exception =>
      println(s"countDistinctColumn out of range: ${e.getClass.getSimpleName}: ${e.getMessage}")
```

```output
collect: List(4, 7, 2, 9)
collect with options: List(4, 7, 2, 9)
count: 4
take(2): List(4, 7)
first: 4
collectColumns batches: 2
openColumns batches: 2
sum int: 22
groupedSum: 100
fold: 22
reduce max: 9
aggregate: 22
foreach visited: 4
countMeasured: 4, outputRows: None, columnarPath: true
explain: path: columnar
sumLongColumn: 40
minIntColumn: 1
maxIntColumn: 4
minLongColumn: 10
maxLongColumn: 30
countDistinctColumn day: 3
empty count: 0
empty sum: 0
empty take: List()
empty fold: 100
empty aggregate: 7
empty groupedSum: 0
empty first: NoSuchElementException: Collection is empty
empty reduce: NoSuchElementException: Collection is empty
all-null sumLongColumn: 0
all-null minIntColumn: 0
all-null countDistinctColumn: 0
sumLongColumn on int: ScarletUserFailure: column 0 is Int32(1), expected a long
countDistinctColumn out of range: IllegalArgumentException: column 5 outside width 3
```
