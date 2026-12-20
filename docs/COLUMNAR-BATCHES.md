# Scarlet columnar batch reference

How a JVM host builds columnar input and reads columnar results: the `WideInput` builders and
their ownership contracts, the `collectColumns` and `openColumns` actions, the read-only
`ColumnarBatch` view of one result partition, and the `ColumnarCursor` that streams them. Every
claim cites the code on `origin/main`; docs only, this document adds no API. Citations without a
module prefix are relative to `modules/scarlet-core/src/main/scala/com/ewoodbury/scarlet/core/`
(`WideColumns.scala`, `ColumnarBatch.scala`, `ColumnarCursor.scala`, `DecimalRules.scala`,
`WideSchema.scala`) or `modules/scarlet-api/src/main/scala/com/ewoodbury/scarlet/api/`
(`DistCollection.scala`, `DistCollectionSource.scala`, `DistCollectionActions.scala`,
`DistCollectionColumnar.scala`, `ScarletEngine.scala`), as named.

## Input: `WideInput` and its builders

A `WideInput` is one named column: a `name`, a `length`, and the values. The copying builders
copy the arrays; the `owned*` builders take the caller's arrays without copying, under their
ownership contract (`WideColumns.scala:81-88`). The sealed trait has seven kinds, matching `ColumnKind`
(`WideSchema.scala:18-20`): `Int32`, `Int64`, `Float64`, `Float32`, `Bool`, `Utf8`, and
`Decimal(precision, scale)`.

### Copying builders

The plain builders clone the arrays they are given, so a caller may keep and later modify its
arrays without leaking into the collection (`WideColumns.scala:156-239`; the isolation is pinned
by `modules/scarlet-tests/src/test/scala/externaluser/ColumnarBatchExternal.scala:123-132`, which
writes to a source array after building and still collects the original values):

| Builder | Kind | Notes | Source |
| --- | --- | --- | --- |
| `ints(name, values)` | `Int32` | name must not be empty (`:157`) | `WideColumns.scala:156-158` |
| `nullableInts(name, values, present)` | `Int32` | nulls via the presence mask | `WideColumns.scala:160-162` |
| `longs(name, values)` | `Int64` | | `WideColumns.scala:181-182` |
| `nullableLongs(name, values, present)` | `Int64` | | `WideColumns.scala:184-186` |
| `doubles(name, values)` | `Float64` | | `WideColumns.scala:188-189` |
| `nullableDoubles(name, values, present)` | `Float64` | | `WideColumns.scala:191-193` |
| `bools(name, values)` | `Bool` | | `WideColumns.scala:195-196` |
| `nullableBools(name, values, present)` | `Bool` | | `WideColumns.scala:198-200` |
| `strings(name, values)` | `Utf8` | | `WideColumns.scala:202-203` |
| `nullableStrings(name, values, present)` | `Utf8` | the value array must not contain null; a null is `column <name> stores null in the value array` (`:208`) | `WideColumns.scala:206-209` |
| `floats(name, values)` | `Float32` | | `WideColumns.scala:234-235` |
| `nullableFloats(name, values, present)` | `Float32` | | `WideColumns.scala:237-239` |
| `decimals(name, precision, scale, values)` | `Decimal` | values are unscaled longs at `scale`; every value must fit `precision` | `WideColumns.scala:211-212` |
| `nullableDecimals(name, precision, scale, values, present)` | `Decimal` | every present value must fit `precision`: `decimal value does not fit precision <p>` (`:227-229`) | `WideColumns.scala:215-232` |

Every nullable builder first runs `requireLength` (`WideColumns.scala:450-452`): the name must not
be empty (`column name must not be empty`) and the presence array must match the value array —
otherwise `column <name> presence length <present> does not match <values>`. A decimal target runs
`DecimalRules.check(precision, scale)` (`DecimalRules.scala:21-29`): `precision` is 1 to 18
(`decimal precision <p>`) and `scale` is 0 to `precision` (`decimal scale <s> outside precision
<p>`); a present value fits when it has at most `precision` digits and zero fits every precision
(`DecimalRules.scala:36-39`). `WideInput.ofCells(field, cells)` builds a column of `field`'s kind
from cells: a null cell is absent, any other kind is `<name> is <cell>, expected <kind>`
(`WideColumns.scala:93-123`, `:153-154`).

### Owned builders

The `owned*` builders take the caller's arrays without copying, under one documented contract,
repeated verbatim on every owned builder: the caller must not modify the arrays after the call;
the partition and the engine's encoded batch may share them and never write them
(`WideColumns.scala:241-244`, `:249-253`, `:261-265`, `:286-290`, `:311-315`, `:336-340`,
`:366-370`, `:391-395`, `:404-409`):

| Builder | Kind | Source |
| --- | --- | --- |
| `ownedInts(name, values)` / `ownedNullableInts(name, values, present)`, alias `ownedInts(name, values, present)` | `Int32` | `WideColumns.scala:246-259` |
| `ownedLongs` / `ownedNullableLongs` + alias | `Int64` | `WideColumns.scala:266-284` |
| `ownedDoubles` / `ownedNullableDoubles` + alias | `Float64` | `WideColumns.scala:291-309` |
| `ownedBools` / `ownedNullableBools` + alias | `Bool` | `WideColumns.scala:316-334` |
| `ownedStrings` / `ownedNullableStrings` + alias | `Utf8` | `WideColumns.scala:341-364` |
| `ownedFloats` / `ownedNullableFloats` + alias | `Float32` | `WideColumns.scala:371-389` |
| `ownedDecimals` / `ownedNullableDecimals` + alias | `Decimal` | `WideColumns.scala:396-430` |

The owned nullable int builder also derives `fullyPresent` from the mask — `true` only when every
flag is `true`, which lets the wide scan encode an all-valid bitmap without packing the flags row
by row (`WideColumns.scala:164-171`, `:254-255`). The four-argument `ownedInts` with an explicit
`fullyPresent` flag is `private[scarlet]` (`WideColumns.scala:172-179`); the public surface is the
two- and three-argument forms. The owned string builders refuse a null in the value array
(`WideColumns.scala:339`, `:347`, `:432-436`), and owned decimals run the same `DecimalRules.check`
and fit checks, for all values (dense) or the present ones (nullable) (`WideColumns.scala:417-420`,
`:438-448`).

### Assembling a table

`WideColumns.apply(inputs)` validates a vector of inputs (`WideColumns.scala:67-79`): at least one
column (`a wide row needs at least one column`), equal lengths (`column <name> has length <l>,
expected <w>`), and unique names (`column names must be unique`). A `ColumnField` itself requires a
non-empty name and validates a decimal kind the same way (`WideSchema.scala:23-27`).

`DistCollection.ofColumns(inputs, numPartitions)` builds the collection: each partition is a
`WideColumns` slice of the same schema, including an empty slice, and the caller's arrays are
not retained: each partition slice copies its rows into new arrays
(`WideColumns.scala:39-46`; `DistCollection.scala:627-634`,
`DistCollectionSource.scala:80-86`). The split is deterministic and order-preserving: exactly
`numPartitions` contiguous ranges, the first `length % numPartitions` ranges receive one extra
index, and `numPartitions` must be positive (`Number of partitions must be positive.`,
`DistCollectionSource.scala:101-120`). `ScarletEngine.ofColumns` builds the same collection
(`ScarletEngine.scala:80-85`).

## Output: `collectColumns` and `openColumns`

The actions live on `DistCollection` and need the element type to be `WideRow` (a `=:= WideRow`
evidence parameter, `DistCollectionActions.scala:45`, `:52`, `:61`, `:68`):

| Action | What it returns | When the query runs | Source |
| --- | --- | --- | --- |
| `collectColumns()` | one `ColumnarBatch` per result partition — a read-only columnar view with the same schema, nulls, and row order as `collect` | at the call | `DistCollectionActions.scala:39-46` |
| `collectColumns(options)` | the same batches, with per-query `QueryOptions` applied the way `collect(options)` applies them; explicit options override options retained from SQL | at the call | `DistCollectionActions.scala:48-53` |
| `openColumns()` | a closeable `ColumnarCursor` over the batches | at the call | `DistCollectionActions.scala:55-62` |
| `openColumns(options)` | the same cursor, with per-query `QueryOptions` applied the way `collect(options)` applies them | at the call | `DistCollectionActions.scala:64-69` |

`collectColumns(options)` is the options overload. `QueryOptions.using(options)` around the
no-options action applies options when the call has none (`QueryOptions.using` is
`modules/scarlet-core/src/main/scala/com/ewoodbury/scarlet/core/QueryOptions.scala:71`). Actions
on a collection returned by `Sql.run` with per-query options run under those options unless the
action carries its own, which override (the trait Scaladoc `DistCollectionActions.scala:7-8`; the
lookup is `withRetainedOptions`, `DistCollectionActions.scala:13-21`).

The partition that already holds columns is viewed without copying; a partition produced on the
row path is packed into columns while preserving row order and schema
(`DistCollectionColumnar.scala:5-23`, `private[scarlet]`; the public Scaladoc states the rule at
`DistCollectionActions.scala:41-43`). A partition produced on the row path also includes row
fallback output — the conversion matches `collect` row for row, which the externaluser suite pins
at `modules/scarlet-tests/src/test/scala/externaluser/ColumnarBatchExternal.scala:108-113`. A
`WideColumns` table also exposes its own view directly: `columnar` shares the table's column
storage (`WideColumns.scala:32-33`).

Under an engine, the same four actions run under the engine's conf and runtime on the calling
thread (`ScarletEngine.scala:105-127`): `engine.collectColumns(collection)`,
`engine.collectColumns(collection, options)`, `engine.openColumns(collection)`, and
`engine.openColumns(collection, options)`. An engine action that has not entered after `close`
fails with `IllegalStateException` (`ScarletEngine.scala:188-191`). A cancelled token makes
`openColumns(options)` throw `CancellationException` at the call, because the query runs when the
method is called (`DistCollectionActions.scala:56-62`; pinned at
`modules/scarlet-tests/src/test/scala/externaluser/ColumnarBatchExternal.scala:115-121`).

## `ColumnarBatch`

A `ColumnarBatch` is a read-only columnar view of one result partition of wide rows
(`ColumnarBatch.scala:3-14`; the constructor is `private[scarlet]`, `:15-17`):

| Member | Meaning | Source |
| --- | --- | --- |
| `fields: Vector[ColumnField]` | the schema, in column order | `ColumnarBatch.scala:18-19` |
| `length: Int` | number of rows | `ColumnarBatch.scala:21-22` |
| `rowCount: Int` | alias for `length` | `ColumnarBatch.scala:24-25` |
| `columnCount: Int` | number of columns | `ColumnarBatch.scala:27-28` |
| `ints(ordinal)` | `Int32` values | `ColumnarBatch.scala:30-35` |
| `longs(ordinal)` | `Int64` or `Decimal` values; decimals are unscaled longs | `ColumnarBatch.scala:37-43` |
| `doubles(ordinal)` | `Float64` values | `ColumnarBatch.scala:45-50` |
| `floats(ordinal)` | `Float32` values | `ColumnarBatch.scala:52-57` |
| `bools(ordinal)` | `Bool` values | `ColumnarBatch.scala:59-64` |
| `strings(ordinal)` | `Utf8` values | `ColumnarBatch.scala:66-71` |
| `presence(ordinal)` | presence bitmap of any column: `true` present, `false` null | `ColumnarBatch.scala:73-83` |

- **The read-only view rule.** Every accessor returns a view over the batch's own storage; the
  caller must not modify a returned array, because doing so can corrupt the batch or a cached
  columnar encoding. Copy an array before changing it (`ColumnarBatch.scala:7-9`, repeated on
  every accessor's Scaladoc).
- **Placeholders at a clear presence bit.** A clear presence bit is a null: the value slot is
  zero, `false`, or `""`, and readers must not treat it as a value (`WideColumns.scala:10-11`;
  the row-packing path writes exactly those placeholders, `WideColumns.scala:95-107`, `:645`). A
  decimal column returns its unscaled `Long` values from `longs`, and the column's
  `ColumnField.kind` is `ColumnKind.Decimal(precision, scale)` (`ColumnarBatch.scala:12-13`).
- **A bad ordinal** throws `IllegalArgumentException` with `column <ordinal> outside width
  <width>` (`ColumnarBatch.scala:85-90`); the same message shapes a ragged row while packing
  (`ColumnarBatch.scala:109-118`).
- **A wrong kind** throws `IllegalArgumentException` with `column <ordinal> is <kind>, expected
  <expected>` — for example `doubles(0)` on an `Int32` column is `column 0 is Int32, expected
  Float64` (`ColumnarBatch.scala:92-95`; pinned at
  `modules/scarlet-tests/src/test/scala/externaluser/ColumnarBatchExternal.scala:71`).

## `ColumnarCursor`

A `ColumnarCursor` is a forward-only, closeable cursor over `ColumnarBatch` partitions: an
`Iterator[ColumnarBatch]` with `AutoCloseable` (`ColumnarCursor.scala:5-12`).

- `hasNext` and `next` behave like an `Iterator` (`ColumnarCursor.scala:8`).
- `close` is idempotent (`ColumnarCursor.scala:8`, `:37-38`).
- After close, after an error, or after the last batch is consumed, `hasNext` is false and `next`
  throws `NoSuchElementException` (`ColumnarCursor.scala:8-10`). The implementation closes itself
  when the last batch is handed out (`ColumnarCursor.scala:24`, `:34`), so a `next` after a fully
  consumed cursor throws `columnar cursor is exhausted` (`:30-32`) and a `next` after an explicit
  `close` throws `columnar cursor is closed` (`:27-28`).
- The implementation releases the resources it holds at that point (`ColumnarCursor.scala:10`);
  for the batched cursor that is dropping the underlying iterator (`ColumnarCursor.scala:37-38`).
  The query itself runs when `openColumns` is called, so an error such as cancellation surfaces
  from that call, not from the cursor (`DistCollectionActions.scala:56-62`).
- Close it early with `try`/`finally` when stopping before the end
  (`DistCollectionActions.scala:59`).

The I/O readers documented in `docs/IO-FORMATS.md` expose their own larger-than-heap batch
iterators on the input side; this document covers the result-side columnar API only.

## Examples

Short examples using only the public APIs on `origin/main`, in the style of the `externaluser`
suites. Both compile and run against the built modules (Scala 3.10.1, Homebrew JDK 17).

### Building input and reading batches

```scala
import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.{WideInput, WideRow}

object ColumnarBatchesInput:
  def main(args: Array[String]): Unit =
    // A copying builder clones the array: this later write does not leak in.
    val ids = Array(1, 2, 3, 4)
    val copied = WideInput.ints("id", ids)
    ids(0) = 99
    // Owned builders keep the caller's arrays; nobody writes them afterwards.
    val sales: DistCollection[WideRow] = DistCollection.ofColumns(
      Vector(
        copied,
        WideInput.ownedNullableStrings(
          "note",
          Array("a", "", "c", "d"),
          Array(true, false, true, true),
        ),
        WideInput.ownedNullableDecimals(
          "price",
          6,
          2,
          Array(125L, 0L, 250L, 400L),
          Array(true, false, true, true),
        ),
      ),
      2,
    )
    sales.collectColumns().foreach { batch =>
      println(batch.fields.map(field => s"${field.name}: ${field.kind}").mkString(", "))
      val notes = batch.presence(1)
      batch.strings(1).zipWithIndex.foreach { (text, row) =>
        // A clear presence bit is a null; the value slot is a placeholder.
        if notes(row) then println(s"note $row = $text")
      }
      // A decimal column reads its unscaled longs through longs.
      println(batch.longs(2).mkString(","))
      println(s"rows ${batch.length}, columns ${batch.columnCount}")
    }
```

### Streaming with a cursor, and under an engine

```scala
import com.ewoodbury.scarlet.api.{DistCollection, ScarletEngine}
import com.ewoodbury.scarlet.core.{ScarletConf, WideInput, WideRow}

object ColumnarBatchesCursor:
  def main(args: Array[String]): Unit =
    val numbers: DistCollection[WideRow] = DistCollection.ofColumns(
      Vector(WideInput.ints("n", Array(1, 2, 3, 4, 5, 6, 7))),
      2,
    )
    // The query runs when openColumns is called; the cursor streams the batches.
    val cursor = numbers.openColumns()
    var seen = 0
    while cursor.hasNext do seen += cursor.next().length
    cursor.close() // idempotent; the last next() already closed it
    println(s"seen $seen") // 7
    // An early close makes hasNext false and next throw NoSuchElementException.
    val early = numbers.openColumns()
    early.next()
    early.close()
    println(s"early closed, hasNext = ${early.hasNext}")
    // The engine actions run the same collections under the engine's conf.
    val engine = ScarletEngine(ScarletConf(threadPoolSize = 2))
    try
      val engineCursor = engine.openColumns(numbers)
      while engineCursor.hasNext do
        engineCursor.next().ints(0).foreach(value => print(s"$value "))
      println()
    finally engine.close()
```
