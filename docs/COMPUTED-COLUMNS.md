# Computed columns

`Dataset.compute` appends one column built by a `ColumnExpr`. Checked on `origin/main`
(`0b0db22b`). The method row is in [DATASET-API.md](DATASET-API.md). Kind storage
is in [COLUMN-KINDS.md](COLUMN-KINDS.md). The SQL names for these expressions are in
[SQL-REFERENCE.md](SQL-REFERENCE.md) (Scalar function catalog). This page is the programmatic
`compute` path.

## compute

`compute(expr, name)` requires a `Row` collection (`Dataset.scala:74`). It asks
`WideFields.known` for the input fields and throws
`IllegalArgumentException("a computed column needs known input columns")` when that is empty
(`:75-77`). A known schema is the one already stored on the plan (`WideFields.scala:3-7`,
`:11-43`): a table scan, a source whose every partition is wide columns of the same fields, or a
relational operator `knownRel` can read. A typed element scan, an opaque project, and an
aggregate or sort that carries a pick return none (`WideFields.scala:47-62`).

The call does not run the rows. It returns a new `Dataset` whose plan is
`Rel.Project` (`Dataset.scala:79-83`). Every input column is kept as `Expr.Col(ordinal)`
under its current name, and `Expr.of(expr)` is appended under `name`. The project pick is the
default `None` (`Rel.scala:43`), so a later `knownRel` can see the new field
(`WideFields.scala:53-54`, `Expr.scala:64-75`). An action such as `collect` is what runs it.

`ColumnExpr.checked` runs before that plan is built (`Dataset.scala:78`,
`ColumnExpr.scala:249-256`):

- `require(name.nonEmpty, "column name must not be empty")`.
- `require` that no input field `name.equals` the new name, or `column $name already exists`.
  The check is `String.equals`, so `N` and `n` are different names.
- `resultKind` must be defined, or the call throws
  `$expr does not apply to [kinds]` with the input kinds in order.

Those three throws happen when `compute` is called, before a job starts.

## Ordinals and nesting

Every operand of a `ColumnExpr` is an ordinal into the fields of that call
(`ColumnExpr.scala:51-103`). Ordinal 0 is the first input column. An ordinal past the width makes
`resultKind` return `None` (`field` is `fields.lift`, `:556-557`), so `checked` refuses the
expression.

A second `compute` sees the column the first one appended. Its ordinal is the previous width.
The expression of one call cannot name the column that same call is appending: the ordinals are
the inputs only. A literal inside the expression is not an ordinal. `Substr`'s start and length
are `Int` arguments, not columns (`:62`, `:186-189`). `Trim`'s character list, when set, is an
ordinal (`:66`, `:492-505`).

## Arithmetic

`Add`, `Sub`, `Mul`, and `Div` take two ordinals. Null in either input yields null
(`ColumnExpr.scala:6-7`). The result kind is the wider numeric kind: `Float64`, then `Float32`,
then `Int64`, then `Int32` (`wider`, `:258-264`, ranks at `:565-570`). `Date`, `Timestamp`,
`Bool`, `Utf8`, and `Decimal` are not in that rank.

A decimal add, subtract, or multiply stays exact (`DecimalRules.scala:4-9`). An `Int32` beside a
decimal is promoted to `decimal(10, 0)`, and an `Int64` to `decimal(18, 0)` (`decimalParts`,
`ColumnExpr.scala:353-357`). A decimal beside `Float32` or `Float64` widens to `Float64`
(`decimalFloat`, `:359-364`). Add and subtract use the larger scale; precision is the larger
integer width, plus that scale, plus one carry digit, and is `None` past 18
(`DecimalRules.scala:43-57`). Multiply adds the scales and the precisions, caps precision at 18,
and is `None` when the scale is past 18 (`:59-73`). Divide stores precision 18. Its scale is the
dividend's scale, raised to 4 and capped at 8 (`:75-87`). The quotient rounds half away from zero
(`:125-141`). A present zero divisor throws `IllegalArgumentException("divide by zero")` at
execution (`DecimalRules.scala:135`, `WideExpr.scala:196-200`). A null divisor stays null and is
not that throw. A float quotient follows IEEE 754: a zero divisor gives an infinity or `NaN`. SQL
`/` casts whole numbers and decimals to `Float64` first, so only `//` divides them as they are. A
decimal result that needs a 19th digit throws `decimal value does not fit precision 18` from
`DecimalRules.divide` (`DecimalRules.scala:143-146`, `:259-260`). Beside a decimal of more than 18
digits, as a sum is, every limit of 18 here is 38.

## Literals, compares, and boolean logic

`Lit` of one scalar has that literal's kind (`ColumnExpr.scala:172-173`). A membership list
(`Int32s`, `Int64s`, `Float64s`, `Float32s`, `Bools`, `Utf8s`, `Dates`, `Timestamps`, `Decimals`) is not a column
`compute` can append (`:507-516`). If one reached execution it would throw
`a list is not a computed column` (`WideExpr.scala:228`).

`Compare` yields `Bool` when the two kinds are a `Utf8` pair, a decimal with an int, long, float,
or decimal, two ranked numeric kinds, or two `Date` kinds or two `Timestamp` kinds (`compared` and
`accepts`, `ColumnExpr.scala:299-318`; `temporalPair`, `:314-318`). A `Date` does not compare with
a `Timestamp`, and `Bool` is still not in that set, so those compares are refused by `checked`.
Null in an input yields null (`:7`). A string compare uses `CompareOp.text` (`:47`). A date
compare orders days and a timestamp compare orders microseconds in signed order, and a null on
either side leaves the result null (`WideExpr.scala:273-317`, `compareDays` at `:278-296` and
`compareMicros` at `:299-317`).

`And` and `Or` need two `Bool` inputs and yield `Bool` (`ColumnExpr.scala:176-177`, `:542-547`). A present false
decides `And`, and a present true decides `Or`; otherwise a null side yields null
(`ColumnExpr.scala:7`, `NarrowKernels.scala:324-342`, `BatchFold.scala:42-46`). `Not` of a `Bool`
is `Bool`, and `Not` of null is null (`ColumnExpr.scala:8`, `NarrowKernels.scala:344-347`).
`IsNull` is `Bool` for any present field and is never null: true when the input is null, false
when it is present (`ColumnExpr.scala:47-48`, `:239-240`). `IsTrue` is true only when the input
is true; null or false is false (`:100-103`, `:241-244`).

`Case` needs a `Bool` condition and two arms of one kind (`:233-238`, `:518-528`). A missing arm
is null of the other arm's kind. A null condition yields null, and a null chosen arm yields null.
The unchosen arm is not read. An int arm is not widened to long (`:45-47`).

## Cast

`Cast(input, to)` is accepted only for the pairs in `castKind` (`ColumnExpr.scala:329-347`):

| From | To |
| --- | --- |
| `Int32` or `Int64` | a `Decimal` whose precision and scale `DecimalRules.check` accepts |
| `Decimal` | `Int64` or `Float64` |
| `Int32`, `Int64`, `Bool`, `Utf8`, `Date`, or `Timestamp` | `Utf8` |
| `Utf8` | `Date` or `Timestamp` |
| `Date` | `Timestamp` or `Date` |
| `Timestamp` | `Date` or `Timestamp` |
| a ranked numeric kind | another ranked numeric kind |

A string cast to `Date` or `Timestamp` parses the I/O text forms; `Date` to `Timestamp` is
midnight, `Timestamp` to `Date` floors toward the day, a temporal cast to itself is the identity,
and `Date` or `Timestamp` to `Utf8` writes the I/O text forms (`WideExpr.scala:351-449`).
Anything else is `None` at `checked`. Execution of a cast that the plan still rejects throws
`cannot cast to $to` (`WideExpr.scala:354`). A string that does not parse throws `$text is not a
DATE, expected YYYY-MM-DD` or `$text is not a TIMESTAMP, expected YYYY-MM-DDTHH:MM:SS[.ffffff]`,
and a year outside 0001..9999 has no text (`WideExpr.scala:380`, `:413`, `:437`, `:446`). The
varchar fallback still throws `cannot cast ${logicalType} to varchar` (`WideExpr.scala:449`).

## Strings

A null string input yields null unless a row below says otherwise (`ColumnExpr.scala:14-37`).
The SQL names are in [SQL-REFERENCE.md](SQL-REFERENCE.md).

| Expression | Inputs | Result | Notes |
| --- | --- | --- | --- |
| `Len` | `Utf8` | `Int32` | UTF-16 `String.length` (`TextRule.scala:12`, `ColumnExpr.scala:182-185`) |
| `Substr` | `Utf8`, start `>= 1`, length `>= 0` | `Utf8` | 1-based UTF-16; start past the end is empty; the end is exclusive (`:12-14`, `:186-189`) |
| `Upper`, `Lower`, `Reverse` | `Utf8` | `Utf8` | code points; `ß` becomes `ẞ`; `reverse` keeps a combining mark with its base (`TextRule.scala:13-15`, `:29-30`) |
| `Trim` | `Utf8`, optional `Utf8` list | `Utf8` | default drops Unicode space separators from the named end; an empty list leaves the string (`:15-17`) |
| `Concat` | two `Utf8` | `Utf8` | `skipNull` false: a null side is null. `skipNull` true: a null side is dropped and two nulls are empty (`ColumnExpr.scala:16-17`) |
| `ConcatWs` | `Utf8` separator, `Utf8` parts | `Utf8` | a null separator is null; present parts are joined; every part null is empty (`:17-19`) |
| `Left`, `Right` | `Utf8`, `Int32` or `Int64` count | `Utf8` | a negative count drops that many units from the other end (`:19-20`) |
| `StartsWith`, `EndsWith`, `Contains` | two `Utf8` | `Bool` | case-sensitive; an empty pattern is true (`:21-22`) |
| `Position` | two `Utf8` | `Int32` | 1-based UTF-16 start, or 0 if missing; an empty needle is 1 (`:22-23`) |
| `Replace`, `Translate` | three `Utf8` | `Utf8` | empty search or empty from leaves the string; `translate` maps one code point (`:23-27`) |
| `Ascii` | `Utf8` | `Int32` | first code point, or 0 if empty (`:27-28`) |
| `Chr` | `Int32` | `Utf8` | outside 0..10FFFF or a UTF-16 surrogate throws `Invalid UTF8 Codepoint $code` (`TextRule.scala:113-116`) |
| `SplitPart` | `Utf8`, `Utf8`, `Int32` or `Int64` | `Utf8` | 1-based; 0 or out of range is empty; negative counts from the end; an empty delimiter splits by code point (`:30-32`) |
| `Repeat` | `Utf8`, `Int32` or `Int64` | `Utf8` | a non-positive count is empty; longer than `Int.MaxValue` units throws `repeat count of $units is not supported` (`TextRule.scala:123-128`) |
| `Lpad`, `Rpad` | `Utf8`, `Int32` width, `Utf8` pad | `Utf8` | non-positive width is empty; a longer string keeps that many leading code points; an empty pad throws `Insufficient padding in LPAD` or `RPAD` only when padding is needed (`TextRule.scala:180-187`) |
| `Host` | `Utf8` | `Utf8` | keeps the captured host (`ColumnExpr.scala:190-193`, `WideText.scala:45-54`) |

## Date parts

These read an `Int32` day count or an `Int64` epoch in seconds, not a `Date` or `Timestamp`
column. `resultKind` accepts only those two kinds and yields `Int32`, except `Minute` and
`TruncMinute`, which accept only `Int64` and yield `Int32` and `Int64`
(`ColumnExpr.scala:214-232`, `:549-554`). `hour` and `second` of a day count are 0. `dow` is
Sunday=0 through Saturday=6. `isodow` is Monday=1 through Sunday=7. `week` is the ISO 8601 week
and `isoyear` is the ISO year of that week (`:38-44`). The readers are `DateRule`. A null input
yields null (`:7`).

## Example

This program lives outside the repository. It doubles `n`, then uppercases `label`. The null
`n` stays null in `twice`. `upper` uses ordinal 1, which is still `label` after `twice` was
appended at ordinal 2.

```scala
import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.ColumnExpr

object ComputedColumnsExample:
  def main(args: Array[String]): Unit =
    val rows = Dataset.fromColumns(
      Vector(
        Column.nullableInt32("n", Array(2, 0, 5), Array(true, false, true)),
        Column.utf8("label", Array("ab", "cd", "ef")),
      )
    )
    val summed = rows.compute(ColumnExpr.Add(0, 0), "twice")
    val marked = summed.compute(ColumnExpr.Upper(1), "upper")
    marked.collect().foreach(row => println(row.cells.mkString(",")))
```

```
Int32(2),Utf8(ab),Int32(4),Utf8(AB)
Null,Utf8(cd),Null,Utf8(CD)
Int32(5),Utf8(ef),Int32(10),Utf8(EF)
```
