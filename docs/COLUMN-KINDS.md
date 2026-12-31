# Column kinds, cells, and literals

The kinds a host can store today. Checked on `origin/main` (`4e60ba3d`). This document adds
no API. File formats are in [IO-FORMATS.md](IO-FORMATS.md). `DATE` and `TIMESTAMP` are kinds
since 140; `TIME`, `BINARY`, and `UUID` are not kinds yet.

## Kinds and cells

`ColumnKind` (`modules/scarlet-core/src/main/scala/com/ewoodbury/scarlet/core/WideSchema.scala:21-23`)
is `Int32`, `Int64`, `Float64`, `Bool`, `Utf8`, `Float32`, `Date`, `Timestamp`, and
`Decimal(precision, scale)`. A wide row is an ordered list of named columns. There is no nested
row and no array column (`:6-8`). Kernels address columns by ordinal.

`ColumnField(name, kind)` rejects an empty name with `column name must not be empty` (`:25-29`).
A decimal field calls `DecimalRules.check` (`:28`).

`Cell` (`:268-278`) is one value: `Int32`, `Int64`, `Float64`, `Bool`, `Utf8`, `Float32`,
`Date(days)`, `Timestamp(micros)`, `Decimal(precision, scale, value)`,
`WideDecimal(precision, scale, value)`, or `Null`. `Cell.Null`
is a clear validity bit, not a stored zero (`:267`). A null slot in a column is `0`, `0L`,
`0.0`, `0.0f`, `false`, or `""`, and a reader must not treat that slot as a value
(`WideColumns.scala:10-11`). `WideRow` is `fields` plus `cells` (`WideSchema.scala:280`).
`Date` stores days since 1970-01-01; `Timestamp` stores microseconds since
1970-01-01T00:00:00 with no zone (`WideSchema.scala:17-19`).

`WideInput` builds one column. The copying builders clone the arrays (`WideColumns.scala:82-83`):

| Builder | Kind |
| --- | --- |
| `ints` / `nullableInts` | `Int32` (`:168-174`) |
| `longs` / `nullableLongs` | `Int64` (`:193-198`) |
| `doubles` / `nullableDoubles` | `Float64` (`:200-205`) |
| `floats` / `nullableFloats` | `Float32` (`:246-251`) |
| `bools` / `nullableBools` | `Bool` (`:207-212`) |
| `strings` / `nullableStrings` | `Utf8` (`:214-221`) |
| `decimals` / `nullableDecimals` | `Decimal` (`:223-244`) |
| `dates` / `nullableDates` | `Date`; days since 1970-01-01 (`:253-260`) |
| `timestamps` / `nullableTimestamps` | `Timestamp`; microseconds since 1970-01-01T00:00:00, no zone (`:262-272`) |
| `ofCells` | the field's kind; a cell of another kind is refused (`:92-127`) |

A nullable builder requires the presence array to be the same length, or
`column NAME presence length P does not match N` (`:483-485`). A string value array must not
contain `null` (`:220`). `WideColumns(inputs)` requires one column, equal lengths, and unique
names (`:67-79`). `DistCollection.ofColumns` partitions those inputs; the caller's arrays are
copied and not retained (`DistCollection.scala:635-636`).

## Decimals

`DecimalRules` is `private[scarlet]` (`DecimalRules.scala:12`). Hosts meet it through
`ColumnField`, `WideInput.decimals`, and `ColumnLiteral.Decimal`.

The precision of an input column is 1 through 18 (`MaxPrecision`, `:14`). Scale is 0 through that precision (`:21-29`).
The stored value is a scaled `Long`: the unscaled integer, multiplied by `10^scale`. It is not
a `Double` (`:6-8`). `0` fits every precision (`:36-40`). A value with too many digits throws
`decimal value does not fit precision N` (`:259-260`). A bad precision throws
`decimal precision N` (`:22-24`). A bad scale throws
`decimal scale S outside precision P` (`:26-28`).

A result can have 38 digits. The sum of a `decimal(p, s)` column is a `decimal(38, s)`, as in
DuckDB, and so is what is computed from it. A value of at most 18 digits is a `Cell.Decimal`
whatever its precision. A longer one is a `Cell.WideDecimal`, whose `value` is the unscaled
`java.math.BigInteger`. In a `ColumnarBatch`, `longs` refuses a column that has such a value, and
`decimals` reads any decimal column as `java.math.BigDecimal`. In Java, `Row.decimal` and
`ColumnView.decimals` do the same, and `Row.values` boxes such a value as its unscaled
`BigInteger`. A result past 38 digits throws `decimal value does not fit precision 38`.
`CAST` to a decimal of more than 18 digits is refused.

The rules below are those for decimals of at most 18 digits. When a side has more, 38 takes the
place of 18.

Add and subtract take the larger scale. Precision is the larger integer width, plus that
scale, plus one digit. The kind is absent when that precision passes 18 (`:47-57`). Multiply
adds the scales and the precisions, caps precision at 18, and is absent when the scale passes
18 (`:63-73`). Divide stores precision 18 and a scale from 4 through 8 (the dividend's scale,
raised to 4 and capped at 8) and rounds half away from zero (`:75-87`, `:125-147`). A zero
divisor throws `divide by zero` (`:135`). A result that needs a 19th digit throws
`decimal precision exceeds 18` (`:209`). Compare aligns the scales by an exact power of ten
(`:149-152`). `canonical` drops trailing zeros; zero is `(0, 0)` (`:158-161`).

## The compare set

`CompareOp` is `Gt`, `Ge`, `Lt`, `Le`, `Eq`, `Ne`, `Like`, `Unlike` (`WideSchema.scala:31-32`).
`ColumnCompare.allows` is the closed set (`:116-138`). The `WideSchema` file comment still says
`Date` and `Timestamp` "sit outside this compare set" (`:17-20`); the code since 141 accepts
them, and the table below follows the code. Line numbers in this section and in "SQL literals
and casts" were checked on `origin/main` `4e60ba3d`.

| Column | Literal | Operators |
| --- | --- | --- |
| `Int32`, `Int64`, `Float64` | the same kind | `Gt` `Ge` `Lt` `Le` `Eq` `Ne` |
| `Float32` | `Float32` (`:62`) | those six (`:120`) |
| `Decimal` | `Decimal` | those six; scales align (`:198-200`) |
| `Bool` | `Bool` | `Eq` and `Ne` only (`:121`, `:192-195`) |
| `Utf8` | `Utf8` | every operator, including `Like` and `Unlike` (`:124`, `:196-197`) |
| `Int32`, `Int64`, `Float64`, `Bool`, `Utf8`, `Decimal`, `Date`, `Timestamp` | a list of that kind (`:68-76`) | `Eq` only (`:125-136`) |
| `Float32` | `Float32s` (`:71`) | `Eq` only (`:128`) |
| `Date` | `Date` (`:66`) | those six (`:132`, `:221-222`); days compare as signed ints |
| `Timestamp` | `Timestamp` (`:67`) | those six (`:133-134`, `:223-225`); microseconds compare as signed longs |

`Date` and `Timestamp` also accept `Dates`/`Timestamps` lists for `Eq` (`:135-136`, `:226-229`);
both ordered comparisons go through `relateSigned` (`:253-261`). `Like` and `Unlike` are not
numeric (`:247-250`) and are not allowed on `Date` or `Timestamp`.
String order is `String.compareTo` (`TextRule.scala:41`). `Like` treats `%` as any sequence and
`_` as one UTF-16 code unit, has no escape, and is case sensitive (`LikeMatch.scala:6-8`). A null
string literal is refused with `a string literal must not be null` (`WideSchema.scala:87`, `:90`,
`:106`, `:108`).

A null cell does not pass `keep` (`:153-155`). The exception is inequality with `false` on a
non-bool column: `allows` is true (`:137`) and `keepsAbsent` is true (`:144-147`), so the null
is kept and a present value is not. That absence compare stays legal on `Float32`, `Date`, and
`Timestamp`. A `Float32` column against an `Int32`, `Float64`, or `Decimal` literal is still not
allowed (`:116-138`). SQL converts a numeric literal beside a `Float32` column to `Float32`
before that check.

A NaN on either side does not pass a `Float32` ordered, equality, or inequality compare,
including `<>` (`relateFloat32`, `:234-245`). A `Float32` `IN` list drops a NaN cell (`:207-208`).
Column-to-column `Float32` `<>` does the same
(`modules/scarlet-columnar/src/main/scala/com/ewoodbury/scarlet/columnar/WideExpr.scala:319-321`),
and `NOT` of a `Float32` compare is the opposite operator (`SqlPred.scala:32-45`), so a NaN
still does not pass. A `Float64` literal `<>` stays raw IEEE (`WideSchema.scala:188-189`), so a
`Float64` NaN passes it. Column-to-column `Float64` `<>` does the same
(`modules/scarlet-columnar/src/main/scala/com/ewoodbury/scarlet/columnar/NarrowKernels.scala:297-300`).

`DistCollection.filterColumn(ordinal, compare)` drops a null in that column, except for the
absence compare above, which keeps the null. A compare the set does not name stays on the row
path (`DistCollection.scala:42-43`).

## SQL literals and casts

An integer token that fits in an `Int` is `ColumnLiteral.Int32`. A wider integer is
`ColumnLiteral.Int64` (`SqlExpr.scala:261-263`). On its own, a fractional token is a scaled
decimal (`:35`): scale is the digits after the dot, and precision is the larger of that scale
and the significant digits, so `0.00` is `decimal(2, 2)`. An exponent is refused. More than 18
digits is refused (`DecimalLiteral.scala:6-19`, `:15-34`). Beside a known column,
`typedLiteral` follows that column (`SqlExpr.scala:223-247`): an integer beside a decimal
gains the decimal's scale (`:257-258`); a fraction beside `Float64` is `ColumnLiteral.Float64`
(`:239`); a fraction beside `Decimal` stays a scaled decimal (`:241`); a fraction, an integer,
or a signed number beside `Float32` is `ColumnLiteral.Float32` of `toFloat` (`:240`,
`literalFor` `:256`, `signedFraction` `:287-290`). `BETWEEN` and `IN` use that literal
(`SqlBetween.scala:285`, `SqlIn.scala:250-252`). So `f = 0.1` matches a stored `0.1f`, and
`f = 16777217` matches the stored `16777217.0f`, which is `16777216.0f`. A non-numeric literal
beside `Float32` stays refused. `typedLiteral` sends a string that is not beside a `Utf8`
column, and any other node, to `SqlDate.literal` (`SqlExpr.scala:243-247`), so a date-shaped
string beside a `Date` or `Timestamp` column becomes `ColumnLiteral.Date` or
`ColumnLiteral.Timestamp` (`SqlDate.scala:64-85`); SQL-REFERENCE.md covers the temporal
compare rules.

`CAST` names (`SqlCast.scala:55-61`): `int` / `integer` / `int4` / `int32` / `signed` are
`Int32`; `bigint` / `int8` / `int64` / `long` are `Int64`; `real` / `float4` / `float` are
`Float32`; `double` / `float8` / `double precision` are `Float64`; unsized `varchar` / `text` /
`string` / `character varying` are `Utf8`; `date` is `Date`; `timestamp` / `timestamp without
time zone` are `Timestamp`. `decimal(p, s)` uses `DecimalRules.check` (`:66-72`). Allowed casts
are int, long, bool, or text to text; int or long to decimal; decimal to `Float64`; int or long
to int or long; int, long, float, or double to float or double; text to DATE or TIMESTAMP,
parsing `YYYY-MM-DD` and `YYYY-MM-DD[T ]HH:MM:SS[.ffffff]`; DATE to TIMESTAMP at midnight;
TIMESTAMP to DATE, truncated toward its day and flooring before the epoch; DATE or TIMESTAMP to
itself; and DATE or TIMESTAMP to unsized varchar, formatted, a year outside 0001..9999 having
no text (`:74-94`). A number beside a temporal kind is refused in both directions (`:20`). A
bare `CAST('...' AS DATE)` or `CAST('...' AS TIMESTAMP)` on a string literal folds as a constant
before the cast is bound (`:33`): `Int32` days, `Int64` seconds for a whole-second timestamp,
and `Timestamp` microseconds for a fraction (`SqlDate.constant` `SqlDate.scala:41-48`).

A compare the set rejects, once a literal exists, throws `OP on KIND is not supported`
(`SqlConvert.scala:748-751`). A numeric literal beside `Float32` is in that set. Assignment
139 added it and is merged as `37f6d47a` (#1015). This document describes the set above.

CSV, NDJSON, and Parquet read and write `DATE` and `TIMESTAMP` as well as the seven
non-temporal kinds (`CsvWriter.scala:18`, `FieldConverter.scala:107-132`,
`NdjsonWriter.scala:17`, `NdjsonParser.scala:16`, `ParquetReader.scala:18-19`,
`ParquetWriter.scala:25-26`). CSV inference never produces `Float32`, `Decimal`, `Date`, or
`Timestamp` (`CsvReader.scala:22-23`). Parquet still refuses `TIMESTAMP(NANOS)`, a TIMESTAMP
without a readable unit, and INT96 (`ParquetFormat.scala:122-127`, `:150-151`). Text forms and
the Parquet annotations are in [IO-FORMATS.md](IO-FORMATS.md).

## Example

This object lives outside `com.ewoodbury.scarlet`. It was compiled with Scala 3.10.1 against
the umbrella `scarlet` classpath and run on Homebrew JDK 17.0.16. `id > 1` keeps two rows.
The absent `qty` prints `Null`, not `Int64(0)`. `a%` keeps `ada` and `al`.

```scala
package com.example

import com.ewoodbury.scarlet.api.{DistCollection, ScarletEngine}
import com.ewoodbury.scarlet.core.*

/** Column kinds, cells, and one filter, outside `com.ewoodbury.scarlet`. */
object KindsExample:
  def main(args: Array[String]): Unit =
    val inputs = Vector(
      WideInput.ints("id", Array(1, 2, 3)),
      WideInput.nullableLongs("qty", Array(10L, 0L, 30L), Array(true, false, true)),
      WideInput.strings("name", Array("ada", "bea", "al")),
      WideInput.decimals("amount", 10, 2, Array(150L, 200L, 50L)),
      WideInput.floats("rate", Array(0.1f, 0.2f, 0.1f)),
    )
    val columns = WideColumns(inputs)
    columns.fields.foreach(field => println(s"field ${field.name} ${field.kind}"))
    println(s"absent ${columns.rows(1).cells(1)}")
    println(s"amount ${columns.rows.head.cells(3)}")
    println(s"rate ${columns.rows.head.cells(4)}")
    val greater = ColumnCompare(CompareOp.Gt, ColumnLiteral.Int32(1))
    println(s"id allows ${greater.allows(ColumnKind.Int32)}")
    println(s"rate allows ${greater.allows(ColumnKind.Float32)}")
    val absentCompare = ColumnCompare(CompareOp.Ne, ColumnLiteral.Bool(false))
    println(s"rate absent ${absentCompare.allows(ColumnKind.Float32)}")
    val like = ColumnCompare(CompareOp.Like, ColumnLiteral.Utf8("a%"))
    val engine = ScarletEngine(
      ScarletConf(maxTaskRetries = 0, baseRetryDelayMs = 1L, maxRetryDelayMs = 1L),
    )
    try
      val table = DistCollection.ofColumns(inputs, 1)
      engine.collect(table.filterColumn(0, greater)).foreach { row =>
        println("gt " + row.cells.map(_.toString).mkString(","))
      }
      engine.collect(table.filterColumn(2, like)).foreach { row =>
        println("like " + row.cells(2))
      }
    finally engine.close()
    println("column-kinds-example-ok")
```

Stdout:

```text
field id Int32
field qty Int64
field name Utf8
field amount Decimal(10,2)
field rate Float32
absent Null
amount Decimal(10,2,150)
rate Float32(0.1)
id allows true
rate allows false
rate absent true
gt Int32(2),Null,Utf8(bea),Decimal(10,2,200),Float32(0.2)
gt Int32(3),Int64(30),Utf8(al),Decimal(10,2,50),Float32(0.1)
like Utf8(ada)
like Utf8(al)
column-kinds-example-ok
```
