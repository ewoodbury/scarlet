# Column kinds, cells, and literals

The kinds a host can store today. Checked on `origin/main` (`13a9d039`). This document adds
no API. File formats are in [IO-FORMATS.md](IO-FORMATS.md). `DATE`, `TIMESTAMP`, `TIME`,
`BINARY`, and `UUID` are not kinds yet.

## Kinds and cells

`ColumnKind` (`modules/scarlet-core/src/main/scala/com/ewoodbury/scarlet/core/WideSchema.scala:18-20`)
is `Int32`, `Int64`, `Float64`, `Bool`, `Utf8`, `Float32`, and `Decimal(precision, scale)`.
A wide row is an ordered list of named columns. There is no nested row and no array column
(`:6-8`). Kernels address columns by ordinal.

`ColumnField(name, kind)` rejects an empty name with `column name must not be empty` (`:22-23`).
A decimal field calls `DecimalRules.check` (`:24-26`).

`Cell` (`:211-219`) is one value: `Int32`, `Int64`, `Float64`, `Bool`, `Utf8`, `Float32`,
`Decimal(precision, scale, value)`, or `Null`. `Cell.Null` is a clear validity bit, not a
stored zero (`:210`). A null slot in a column is `0`, `0L`, `0.0`, `0.0f`, `false`, or `""`,
and a reader must not treat that slot as a value (`WideColumns.scala:11-12`). `WideRow` is
`fields` plus `cells` (`WideSchema.scala:221`).

`WideInput` builds one column. The copying builders clone the arrays (`WideColumns.scala:82-83`):

| Builder | Kind |
| --- | --- |
| `ints` / `nullableInts` | `Int32` (`:156-161`) |
| `longs` / `nullableLongs` | `Int64` (`:181-185`) |
| `doubles` / `nullableDoubles` | `Float64` (`:188-192`) |
| `floats` / `nullableFloats` | `Float32` (`:234-238`) |
| `bools` / `nullableBools` | `Bool` (`:195-199`) |
| `strings` / `nullableStrings` | `Utf8` (`:202-208`) |
| `decimals` / `nullableDecimals` | `Decimal` (`:211-232`) |
| `ofCells` | the field's kind; a cell of another kind is refused (`:92-123`) |

A nullable builder requires the presence array to be the same length, or
`column NAME presence length P does not match N` (`:450-452`). A string value array must not
contain `null` (`:208`). `WideColumns(inputs)` requires one column, equal lengths, and unique
names (`:67-79`). `DistCollection.ofColumns` partitions those inputs; the caller's arrays are
copied and not retained (`DistCollection.scala:633-634`).

## Decimals

`DecimalRules` is `private[scarlet]` (`DecimalRules.scala:12`). Hosts meet it through
`ColumnField`, `WideInput.decimals`, and `ColumnLiteral.Decimal`.

Precision is 1 through 18 (`MaxPrecision`, `:14`). Scale is 0 through that precision (`:21-28`).
The stored value is a scaled `Long`: the unscaled integer, multiplied by `10^scale`. It is not
a `Double` (`:6-8`). `0` fits every precision (`:36-40`). A value with too many digits throws
`decimal value does not fit precision N` (`:259-260`). A bad precision throws
`decimal precision N` (`:22-24`). A bad scale throws
`decimal scale S outside precision P` (`:26-28`).

Add and subtract take the larger scale. Precision is the larger integer width, plus that
scale, plus one digit. The kind is absent when that precision passes 18 (`:47-56`). Multiply
adds the scales and the precisions, caps precision at 18, and is absent when the scale passes
18 (`:63-72`). Divide stores precision 18 and a scale from 4 through 8 (the dividend's scale,
raised to 4 and capped at 8) and rounds half away from zero (`:75-86`, `:125-146`). A zero
divisor throws `divide by zero` (`:135`). A result that needs a 19th digit throws
`decimal precision exceeds 18` (`:209`). Compare aligns the scales by an exact power of ten
(`:149-152`). `canonical` drops trailing zeros; zero is `(0, 0)` (`:158-161`).

## The compare set

`CompareOp` is `Gt`, `Ge`, `Lt`, `Le`, `Eq`, `Ne`, `Like`, `Unlike` (`WideSchema.scala:28-29`).
`ColumnCompare.allows` is the closed set (`:104-119`):

| Column | Literal | Operators |
| --- | --- | --- |
| `Int32`, `Int64`, `Float64` | the same kind | `Gt` `Ge` `Lt` `Le` `Eq` `Ne` |
| `Decimal` | `Decimal` | those six; scales align (`:177-179`) |
| `Bool` | `Bool` | `Eq` and `Ne` only |
| `Utf8` | `Utf8` | every operator, including `Like` and `Unlike` |
| `Int32`, `Int64`, `Float64`, `Bool`, `Utf8`, `Decimal` | a list of that kind | `Eq` only |

`Like` and `Unlike` are not numeric (`:201-204`). String order is `String.compareTo`
(`TextRule.scala:41`). `Like` treats `%` as any sequence and `_` as one UTF-16 code unit, has
no escape, and is case sensitive (`LikeMatch.scala:6-8`). A null string literal is refused
with `a string literal must not be null` (`WideSchema.scala:75-78`, `:93-95`).

A null cell does not pass `keep` (`:134-136`). The exception is inequality with `false` on a
non-bool column: `allows` is true (`:118`) and `keepsAbsent` is true (`:125-128`), so the null
is kept and a present value is not. That absence compare is the only `Float32` compare in the
set. A `Float32` column against an `Int32`, `Float64`, or `Decimal` literal is not allowed
(`:104-119`). There is no `ColumnLiteral.Float32`.

`DistCollection.filterColumn(ordinal, compare)` drops a null in that column, except for the
absence compare above, which keeps the null. A compare the
set does not name stays on the row path (`DistCollection.scala:42-44`).

## SQL literals and casts

An integer token that fits in an `Int` is `ColumnLiteral.Int32`. A wider integer is
`ColumnLiteral.Int64` (`SqlExpr.scala:257-259`). On its own, a fractional token is a scaled
decimal (`:35`): scale is the digits after the dot, and precision is the larger of that scale
and the significant digits, so `0.00` is `decimal(2, 2)`. An exponent is refused. More than 18
digits is refused (`DecimalLiteral.scala:6-19`, `:15-34`). Beside a known column,
`typedLiteral` follows that column (`SqlExpr.scala:223-239`): an integer beside a decimal
gains the decimal's scale (`:253-254`); a fraction beside `Float64` is `ColumnLiteral.Float64`
(`:237`); a fraction beside `Decimal` stays a scaled decimal (`:238`); a fraction beside
`Float32` is `None` (`:239`).

`CAST` names (`SqlCast.scala:50-58`): `int` / `integer` / `int4` / `int32` / `signed` are
`Int32`; `bigint` / `int8` / `int64` / `long` are `Int64`; `real` / `float4` / `float` are
`Float32`; `double` / `float8` / `double precision` are `Float64`; unsized `varchar` / `text` /
`string` / `character varying` are `Utf8`. `decimal(p, s)` uses `DecimalRules.check` (`:60-65`).
Allowed casts are int or bool or text to text, int to decimal, decimal to `Float64`, int to
int, and int or float to float (`:68-81`).

A compare the set rejects, once a literal exists, throws `OP on KIND is not supported`
(`SqlConvert.scala:739-742`). `Float32` has no numeric literal in that set. Assignment 139 is
queued to add Float32 literal compares. This document describes the set above.

CSV, NDJSON, and Parquet read and write these same seven kinds. Inference never produces
`Float32` or `Decimal`. Parquet refuses `DATE`, `TIMESTAMP`, and the other leaves named in
[IO-FORMATS.md](IO-FORMATS.md).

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
