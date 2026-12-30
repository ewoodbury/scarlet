# Scarlet columnar batch reference

How a JVM host builds columnar input and reads columnar results: the `Column` factories
and their copying contracts, the `collectColumns` and `openColumns` actions, the read-only
`ColumnarBatch` view of one result partition, and the `ColumnarCursor` that streams them. Every
claim cites the code on `origin/main`; docs only, this document adds no API. Citations without a
module prefix are relative to `modules/scarlet-core/src/main/scala/com/ewoodbury/scarlet/core/`
(`ColumnarBatch.scala`, `ColumnarCursor.scala`, `DecimalRules.scala`,
`WideSchema.scala`) or `modules/scarlet-api/src/main/scala/com/ewoodbury/scarlet/api/`
(`Column.scala`, `Dataset.scala`, `DatasetSource.scala`, `DatasetActions.scala`,
`DatasetColumnar.scala`, `ScarletEngine.scala`), as named. Internal `WideInput` and
`WideColumns` citations name `modules/scarlet-core/src/main/scala/com/ewoodbury/scarlet/core/internal/`.

## Input: `Column` factories

A `Column` is one named column built by a factory below. Each factory wraps an internal
`WideInput` (`modules/scarlet-core/src/main/scala/com/ewoodbury/scarlet/core/internal/WideInput.scala:17`),
a `private[scarlet]` sealed trait with a `name`, a `length`, and the values. The factories copy
the arrays; there is no public owned (non-copying) factory. The trait has kinds matching
`ColumnKind` (`WideSchema.scala:21-23`): `Int32`, `Int64`, `Float64`, `Float32`, `Bool`, `Utf8`,
`Date`, `Timestamp`, `Time`, `Binary`, `Uuid`, and `Decimal(precision, scale)`. `Date` is days
since 1970-01-01; `Timestamp` is microseconds since 1970-01-01T00:00:00 with no zone
(`WideSchema.scala:17-19`).

### Copying factories

The factories clone the arrays they are given, so a caller may keep and later modify its
arrays without leaking into the collection (`Column.scala:32-122`; the isolation is pinned
by `modules/scarlet-tests/src/test/scala/externaluser/ColumnarBatchExternal.scala:140-149`, which
writes to a source array after building and still collects the original values):

| Factory | Kind | Notes |
| --- | --- | --- |
| `int32(name, values)` | `Int32` | name must not be empty |
| `nullableInt32(name, values, present)` | `Int32` | nulls via the presence mask |
| `int64(name, values)` | `Int64` | |
| `nullableInt64(name, values, present)` | `Int64` | |
| `float64(name, values)` | `Float64` | |
| `nullableFloat64(name, values, present)` | `Float64` | |
| `bool(name, values)` | `Bool` | |
| `nullableBool(name, values, present)` | `Bool` | |
| `utf8(name, values)` | `Utf8` | |
| `nullableUtf8(name, values, present)` | `Utf8` | the value array must not contain null; a null is `column <name> stores null in the value array` |
| `float32(name, values)` | `Float32` | |
| `nullableFloat32(name, values, present)` | `Float32` | |
| `decimal(name, precision, scale, values)` | `Decimal` | values are unscaled longs at `scale`; every value must fit `precision` |
| `nullableDecimal(name, precision, scale, values, present)` | `Decimal` | every present value must fit `precision`: `decimal value does not fit precision <p>` |
| `date(name, values)` | `Date` | days since 1970-01-01 |
| `nullableDate(name, values, present)` | `Date` | a clear presence bit is null and stores `0` |
| `timestamp(name, values)` | `Timestamp` | microseconds since 1970-01-01T00:00:00, no zone |
| `nullableTimestamp(name, values, present)` | `Timestamp` | a clear presence bit is null and stores `0` |
| `time(name, values)` / `nullableTime(...)` | `Time` | |
| `binary(name, values)` / `nullableBinary(...)` | `Binary` | |
| `uuid(name, msbs, lsbs)` / `nullableUuid(...)` | `Uuid` | |

Every nullable factory first runs the internal `requireLength`: the name must not be empty
(`column name must not be empty`) and the presence array must match the value array —
otherwise `column <name> presence length <present> does not match <values>`
(`WideInput.scala:66-68`). A decimal target runs `DecimalRules.check(precision, scale)`
(`DecimalRules.scala:21-29`): `precision` is 1 to 18 (`decimal precision <p>`) and `scale` is 0
to `precision` (`decimal scale <s> outside precision <p>`); a present value fits when it has at
most `precision` digits and zero fits every precision (`DecimalRules.scala:36-40`). The internal
`WideInput.ofCells(field, cells)` builds a `WideInput` of `field`'s kind from cells: a null cell
is absent, any other kind is `<name> is <cell>, expected <kind>` (`WideInput.scala:20-22`).

### Owned builders (internal only)

The `owned*` builders exist only on the internal `WideInput` object, not on the public
`Column` factories. They take the caller's arrays without copying, under one documented contract:
the caller must not modify the arrays after the call; the partition and the engine's encoded
batch may share them and never write them (`WideInput.scala:306-460`):

| Builder | Kind |
| --- | --- |
| `ownedInts(name, values)` / `ownedNullableInts(name, values, present)`, alias `ownedInts(name, values, present)` | `Int32` |
| `ownedLongs` / `ownedNullableLongs` + alias | `Int64` |
| `ownedDoubles` / `ownedNullableDoubles` + alias | `Float64` |
| `ownedBools` / `ownedNullableBools` + alias | `Bool` |
| `ownedStrings` / `ownedNullableStrings` + alias | `Utf8` |
| `ownedFloats` / `ownedNullableFloats` + alias | `Float32` |
| `ownedDecimals` / `ownedNullableDecimals` + alias | `Decimal` |

There are no owned `Date` or `Timestamp` builders; use the copying `date`/`timestamp` factories
above. The owned nullable int builder also derives `fullyPresent` from the mask — `true` only
when every flag is `true`, which lets the wide scan encode an all-valid bitmap without packing
the flags row by row. The four-argument `ownedInts` with an explicit `fullyPresent` flag is
`private[scarlet]` (`WideInput.scala:109-116`); the public surface is the two- and
three-argument forms. The owned string builders refuse a null in the value array, and owned
decimals run the same `DecimalRules.check` and fit checks, for all values (dense) or the present
ones (nullable).

### Assembling a table

The internal `WideColumns.apply(inputs)` validates a vector of inputs
(`modules/scarlet-core/src/main/scala/com/ewoodbury/scarlet/core/internal/WideColumns.scala:96-108`):
at least one column (`a wide row needs at least one column`), equal lengths (`column <name> has
length <l>, expected <w>`), and unique names (`column names must be unique`). A `ColumnField`
itself requires a non-empty name and validates a decimal kind the same way (`WideSchema.scala:25-29`).

`Dataset.fromColumns(inputs)` builds the collection in one partition; each `Column` copies its
rows into new arrays (`modules/scarlet-api/src/main/scala/com/ewoodbury/scarlet/api/Dataset.scala:292-293`).
`ScarletEngine.fromColumns` builds the same collection
(`ScarletEngine.scala:80-85`).

## Output: `collectColumns` and `openColumns`

The actions live on `Dataset` and need the element type to be `Row` (a `=:= Row`
evidence parameter, `DatasetActions.scala:45`, `:52`, `:61`, `:68`):

| Action | What it returns | When the query runs | Source |
| --- | --- | --- | --- |
| `collectColumns()` | one `ColumnarBatch` per result partition — a read-only columnar view with the same schema, nulls, and row order as `collect` | at the call | `DatasetActions.scala:39-46` |
| `collectColumns(options)` | the same batches, with per-query `QueryOptions` applied the way `collect(options)` applies them; explicit options override options retained from SQL | at the call | `DatasetActions.scala:48-53` |
| `openColumns()` | a closeable `ColumnarCursor` over the batches | at the call | `DatasetActions.scala:55-62` |
| `openColumns(options)` | the same cursor, with per-query `QueryOptions` applied the way `collect(options)` applies them | at the call | `DatasetActions.scala:64-69` |

`collectColumns(options)` is the options overload. `QueryOptions.using(options)` around the
no-options action applies options when the call has none (`QueryOptions.using` is
`modules/scarlet-core/src/main/scala/com/ewoodbury/scarlet/core/QueryOptions.scala:71`). Actions
on a collection returned by `Sql.run` with per-query options run under those options unless the
action carries its own, which override (the trait Scaladoc `DatasetActions.scala:7-8`; the
lookup is `withRetainedOptions`, `DatasetActions.scala:13-21`).

The partition that already holds columns is viewed without copying; a partition produced on the
row path is packed into columns while preserving row order and schema
(`DatasetColumnar.scala:5-23`, `private[scarlet]`; the public Scaladoc states the rule at
`DatasetActions.scala:41-43`). A partition produced on the row path also includes row
fallback output — the conversion matches `collect` row for row, which the externaluser suite pins
at `modules/scarlet-tests/src/test/scala/externaluser/ColumnarBatchExternal.scala:108-113`. A
`WideColumns` table also exposes its own view directly: `columnar` shares the table's column
storage (`modules/scarlet-core/src/main/scala/com/ewoodbury/scarlet/core/internal/WideColumns.scala:43`).

Under an engine, the same four actions run under the engine's conf and runtime on the calling
thread (`ScarletEngine.scala:105-127`): `engine.collectColumns(collection)`,
`engine.collectColumns(collection, options)`, `engine.openColumns(collection)`, and
`engine.openColumns(collection, options)`. An engine action that has not entered after `close`
fails with `IllegalStateException` (`ScarletEngine.scala:188-191`). A cancelled token makes
`openColumns(options)` throw `CancellationException` at the call, because the query runs when the
method is called (`DatasetActions.scala:56-62`; pinned at
`modules/scarlet-tests/src/test/scala/externaluser/ColumnarBatchExternal.scala:115-120`).

## `ColumnarBatch`

A `ColumnarBatch` is a read-only columnar view of one result partition of wide rows
(`ColumnarBatch.scala:3-16`; the constructor is `private[scarlet]`, `:17-19`):

| Member | Meaning | Source |
| --- | --- | --- |
| `fields: Vector[ColumnField]` | the schema, in column order | `ColumnarBatch.scala:20-21` |
| `length: Int` | number of rows; `private[scarlet]` | `ColumnarBatch.scala:25` |
| `rowCount: Int` | public alias for `length` | `ColumnarBatch.scala:28` |
| `columnCount: Int` | number of columns | `ColumnarBatch.scala:29-30` |
| `ints(ordinal)` | `Int32` values | `ColumnarBatch.scala:32-37` |
| `longs(ordinal)` | `Int64` or `Decimal` values; decimals are unscaled longs | `ColumnarBatch.scala:39-45` |
| `doubles(ordinal)` | `Float64` values | `ColumnarBatch.scala:47-52` |
| `floats(ordinal)` | `Float32` values | `ColumnarBatch.scala:54-59` |
| `bools(ordinal)` | `Bool` values | `ColumnarBatch.scala:61-66` |
| `strings(ordinal)` | `Utf8` values | `ColumnarBatch.scala:68-73` |
| `dates(ordinal)` | `Date` values: days since 1970-01-01 | `ColumnarBatch.scala:75-81` |
| `timestamps(ordinal)` | `Timestamp` values: microseconds since 1970-01-01T00:00:00, no zone | `ColumnarBatch.scala:83-89` |
| `presence(ordinal)` | presence bitmap of any column: `true` present, `false` null | `ColumnarBatch.scala:91-103` |

- **The read-only view rule.** Every accessor returns a view over the batch's own storage; the
  caller must not modify a returned array, because doing so can corrupt the batch or a cached
  columnar encoding. Copy an array before changing it (`ColumnarBatch.scala:6-10`, repeated on
  every accessor's Scaladoc).
- **Placeholders at a clear presence bit.** A clear presence bit is a null: the value slot is
  zero, `false`, or `""`, and readers must not treat it as a value (the row-packing path writes
exactly those placeholders; `ColumnarBatch.scala:130-149`). A decimal column returns its unscaled `Long` values from `longs`,
  and the column's `ColumnField.kind` is `ColumnKind.Decimal(precision, scale)`
  (`ColumnarBatch.scala:12-13`). A date column returns days since 1970-01-01 from `dates`, and a
  timestamp column returns microseconds since 1970-01-01T00:00:00 with no zone from `timestamps`
  (`ColumnarBatch.scala:13-15`).
- **A bad ordinal** throws `IllegalArgumentException` with `column <ordinal> outside width
  <width>` (`ColumnarBatch.scala:105-110`); the same message shapes a ragged row while packing
  (`ColumnarBatch.scala:138-146`).
- **A wrong kind** throws `IllegalArgumentException` with `column <ordinal> is <kind>, expected
  <expected>` — for example `doubles(0)` on an `Int32` column is `column 0 is Int32, expected
  Float64` (`ColumnarBatch.scala:112-115`; pinned at
  `modules/scarlet-tests/src/test/scala/externaluser/ColumnarBatchExternal.scala:71`).

## `ColumnarCursor`

A `ColumnarCursor` is a forward-only, closeable cursor over `ColumnarBatch` partitions: an
`Iterator[ColumnarBatch]` with `AutoCloseable` (`ColumnarCursor.scala:5-12`).

- `hasNext` and `next` behave like an `Iterator` (`ColumnarCursor.scala:8`).
- `close` is idempotent (`ColumnarCursor.scala:8`, `:43-44`).
- After close, after an error, or after the last batch is consumed, `hasNext` is false and `next`
  throws `NoSuchElementException` (`ColumnarCursor.scala:8-10`). The implementation closes itself
  when `hasNext` finds no batch or the last batch is handed out (`ColumnarCursor.scala:30`, `:40`),
  so a `next` on a closed cursor throws `columnar cursor is closed` (`:33-34`); when the
  underlying iterator is empty while the cursor is still open, `next` throws `columnar cursor is
  exhausted` (`:36-38`).
- The implementation releases the resources it holds at that point (`ColumnarCursor.scala:10`);
  for the batched cursor that is dropping the underlying iterator (`ColumnarCursor.scala:43-44`).
  The query itself runs when `openColumns` is called, so an error such as cancellation surfaces
  from that call, not from the cursor (`DatasetActions.scala:56-62`).
- Close it early with `try`/`finally` when stopping before the end
  (`DatasetActions.scala:59`).

The I/O readers documented in `docs/IO-FORMATS.md` expose their own larger-than-heap batch
iterators on the input side; this document covers the result-side columnar API only.

## Examples

Short examples using only the public APIs on `origin/main`, in the style of the `externaluser`
suites. Both compile and run against the built modules (Scala 3.10.1, Homebrew JDK 17).

### Building input and reading batches

```scala
import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.Row

object ColumnarBatchesInput:
  def main(args: Array[String]): Unit =
    // All factories copy the arrays: this later write does not leak in.
    val ids = Array(1, 2, 3, 4)
    val copied = Column.int32("id", ids)
    ids(0) = 99
    val sales: Dataset[Row] = Dataset.fromColumns(
      Vector(
        copied,
        Column.nullableUtf8(
          "note",
          Array("a", "", "c", "d"),
          Array(true, false, true, true),
        ),
        Column.nullableDecimal(
          "price",
          6,
          2,
          Array(125L, 0L, 250L, 400L),
          Array(true, false, true, true),
        ),
      )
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
      println(s"rows ${batch.rowCount}, columns ${batch.columnCount}")
    }
```

### Streaming with a cursor

```scala
import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.Row

object ColumnarBatchesCursor:
  def main(args: Array[String]): Unit =
    val numbers: Dataset[Row] = Dataset.fromColumns(
      Vector(Column.int32("n", Array(1, 2, 3, 4, 5, 6, 7)))
    )
    // The query runs when openColumns is called; the cursor streams the batches.
    val cursor = numbers.openColumns()
    var seen = 0
    while cursor.hasNext do seen += cursor.next().rowCount
    cursor.close() // idempotent; the last next() already closed it
    println(s"seen $seen") // 7
    // An early close makes hasNext false and next throw NoSuchElementException.
    val early = numbers.openColumns()
    early.next()
    early.close()
    println(s"early closed, hasNext = ${early.hasNext}")
```
