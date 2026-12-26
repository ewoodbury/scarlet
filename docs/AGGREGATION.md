# Aggregation and grouping reference

How a JVM host groups wide rows with `groupColumns`, chooses a `Measure`, and reads the related
wide aggregates. Every claim cites the code on `origin/main` (`ae475c65`); docs only, this
document adds no API. Citations without a module prefix are relative to
`modules/scarlet-api/src/main/scala/com/ewoodbury/scarlet/api/` (`DistCollection.scala`,
`GroupPlan.scala`), `modules/scarlet-core/src/main/scala/com/ewoodbury/scarlet/core/` (`Measure.scala`,
`GroupShape.scala`, `GroupList.scala`, `WideAggregate.scala`, `ScarletConf.scala`),
`modules/scarlet-columnar/src/main/scala/com/ewoodbury/scarlet/columnar/` (`WideGroup.scala`,
`WideGroupList.scala`), or
`modules/scarlet-execution/src/main/scala/com/ewoodbury/scarlet/execution/`
(`ColumnLower.scala`, `ColumnGroup.scala`, `ColumnSpill.scala`, `WideGroupSpill.scala`,
`DefaultExecutionService.scala`, `WideExtremum.scala`, `WideDistinctCount.scala`), as named.
The programmatic method catalog is [DISTCOLLECTION-API.md](DISTCOLLECTION-API.md); keyed pair
operations are [KEYED-OPERATIONS.md](KEYED-OPERATIONS.md); SQL `GROUP BY` and `HAVING` are
[SQL-REFERENCE.md](SQL-REFERENCE.md); exchange spill is [SPILL-AND-NULLS.md](SPILL-AND-NULLS.md).

## `groupColumns` forms and output columns

All three are lazy `DistCollection[WideRow]` transformations that need `A =:= WideRow` evidence
(`DistCollection.scala:86-114`). The arguments are column ordinals in the input wide row.

| Call | Keys and measures | Output columns, in order | Source |
| --- | --- | --- | --- |
| `groupColumns(key: Int, measure: Int)` | One key column and one measure column | Numeric measure: key, `count`, `sum`, `min`, `max`. String, date, or timestamp measure: key, `count`, `min`, `max` (no `sum`) | `DistCollection.scala:86-93`; `GroupPlan.scala:13-14`, `:86-87`; `WideAggregate.scala:17-39`, `:94-126` |
| `groupColumns(key: Int, key2: Int, measure: Int)` | Two distinct key columns and one measure column; equal ordinals are refused with `group keys must be different columns` | Same bundle with both keys first: `key`, `key2`, then `count`, `sum` (numeric only), `min`, `max` | `DistCollection.scala:105-114`; `GroupPlan.scala:16-18` |
| `groupColumns(keys: Vector[Int], measures: Vector[Measure])` | An ordered list of distinct key ordinals and an ordered list of measures; duplicate keys are refused with `group keys must be different columns` | The key columns in key order, then `count: Int64`, then one column per measure in list order; names are `sum`, `min`, `max`, `distinct`, `present`, with duplicate stems suffixed `2`, `3`, … | `DistCollection.scala:95-103`; `GroupPlan.scala:70-77`; `GroupShape.scala:93-149` |

The one-key and two-key forms store the classic bundle `Sum(measure), Min(measure), Max(measure)`
(`GroupPlan.scala:86-87`); the classic kernel emits `count: Int64`, `sum`, `min`, and `max` in that
order after the key columns (`WideAggregate.scala:94-126`). For a string, date, or timestamp measure the classic
bundle omits `sum` and keeps `count: Int64`, `min`, `max` of the measure's kind (`WideAggregate.scala:108-126`).
The listed form emits the keys, then `ColumnField("count", ColumnKind.Int64)`, then each measure
in list order (`GroupShape.scala:93-124`); a measure column keeps its name and changes only its
kind as described under `Measure` (`GroupShape.scala:139-149`).

The count column is always a `Long` (`ColumnKind.Int64`) and counts rows, including rows whose
measure is null (`WideAggregate.scala:102`, `GroupShape.scala:108`). A sum of an `Int32` or
`Int64` widens to `Int64`; a sum of a `Float64` or `Float32` is `Float64`; a decimal sum has kind
`Decimal(18, scale)`; `Min` and `Max` keep the source kind (`WideAggregate.scala:128-133`;
`GroupShape.scala:167-172`, `:143-144`). A listed shape that matches an existing one-key or
two-key kernel keeps that kernel; otherwise `ColumnLower.lowerGroup` lowers it to
`PhysicalOp.WideGroupList` (`ColumnLower.scala:121-136`; `GroupShape.scala:25-66`).

### Accepted keys

The group key schema accepts `Int32`, `Int64`, `Utf8`, `Decimal`, `Date`, and `Timestamp`
(`GroupShape.scala:161-166`; `GroupList.scala:52-64`, `:87-94`). `Float64`, `Bool`, and `Float32` are
refused as keys (`GroupShape.scala:161-166`; `GroupList.scala:87-94`). The `Date` and `Timestamp`
column kinds (`WideSchema.scala:21-23`, added in 140) became group keys in 141 (#1023). The
one-key and two-key scaladocs name int, long, and string keys (`DistCollection.scala:87-88`,
`:106-107`); decimal keys are accepted by the listed/fold schema and folded by `GroupList`
(`GroupShape.scala:161-163`; `GroupList.scala:52-75`), including the two-key form. A duplicate
key ordinal in the list form is refused (`GroupPlan.scala:70-72`). A decimal key uses the
canonical scaled identity, so equal decimal values at different scales are one group
(`GroupList.scala:13-16`, `:72-75`).

## `Measure`

`Measure` is an enum of five single-column aggregates (`Measure.scala:11-16`); `source` returns
the referenced column ordinal (`Measure.scala:18-24`). Every group also emits the row `count`,
which is not a `Measure` (`Measure.scala:3-9`).

| Measure | Source kinds accepted | Output kind | Null and empty contribution | Source |
| --- | --- | --- | --- | --- |
| `Sum(column)` | `Int32`, `Int64`; `Float64`, `Float32`; `Decimal` | `Int32`/`Int64` → `Int64`; `Float64`/`Float32` → `Float64`; `Decimal(_, scale)` → `Decimal(18, scale)` | Null is skipped; a group that saw no present value is null. Long sums wrap; a decimal sum keeps the source scale and refuses a 19th digit | `GroupShape.scala:139-149`, `:167-172`; `GroupList.scala:7-16`, `:110-117`; `WideGroup.scala:14-17` |
| `Min(column)` / `Max(column)` | `Int32`, `Int64`, `Float64`, `Float32`, `Utf8`, `Decimal`, `Date`, `Timestamp` | The source kind, including decimal precision and scale | Null is skipped; an all-null or empty group emits null. Strings compare with JVM string order | `GroupShape.scala:143-144`, `:174-178`; `GroupList.scala:8-16`, `:119-141` |
| `Distinct(column)` | `Int32`, `Int64`, `Utf8`, `Decimal`, `Date`, `Timestamp` in the listed/fold path; the classic path and the `groupDistinct` helper accept `Int32`, `Int64`, `Utf8`, `Date`, `Timestamp` (not `Decimal`) | `Int64` | Null is skipped, an empty string counts, all-null is zero; a decimal distinct uses the canonical scaled value | `GroupShape.scala:145-146`, `:186-190`; `GroupList.scala:143-157`, `:180`; `WideAggregate.scala:68-73`; `GroupPlan.scala:120-140` |
| `Present(column)` | `Int32`, `Int64`, `Float64`, `Float32`, `Utf8`, `Decimal`, `Date`, `Timestamp` | `Int64` | Counts non-null values; zero when every value is null and zero on an empty group | `GroupShape.scala:147-148`, `:180-184`; `GroupList.scala:159-172`, `:181`; `Measure.scala:6-7` |

`Bool` is not a measure kind. `Date` and `Timestamp` measures accept `Min`, `Max`, `Distinct`,
and `Present`, but `Sum` of a `Date` or `Timestamp` is refused (`Sum` also refuses `Bool` and `Utf8`); a decimal distinct is refused on the
classic path (`GroupShape.scala:167-190`; `GroupList.scala:110-172`). `Distinct` and `Present` do not change the count, sum, min, or max
columns emitted before them (`WideGroup.scala:18-19`). The list/helper names for measures are
fixed in `GroupShape.scala:127-137` (`sum`, `min`, `max`, `distinct`, `present`); duplicate
stems get a numeric suffix (`sum2`, `min2`, …).

## Nulls and empty input

- A null key component folds into its own group, so `(NULL, 1)`, `(NULL, 2)`, and
  `(NULL, NULL)` are distinct groups, and an all-null key emits one group
  (`DistCollection.scala:87-109`; `GroupList.scala:50-79`; `WideGroup.scala:14-15`). A group is
  identified by its keys; decimal keys use the canonical scaled identity (`GroupList.scala:72-75`).
- A null measure increments the group's `count` but is skipped by `Sum`, `Min`, `Max`,
  `Distinct`, and `Present` (`WideGroup.scala:14-17`; `GroupList.scala:8-16`). A group whose
  measures are all null still emits a row: `count` is the row count, `Sum`/`Min`/`Max` are null,
  and `Distinct`/`Present` are zero (`WideGroup.scala:15-16`, `GroupList.scala:9-16`, `:40-45`;
  `WideGroupList.scala:8-11`).
- Empty input emits no rows for a keyed group (`WideGroup.scala:17-18`; `GroupList.scala:8-10`).
  With an empty key list (`Vector.empty`), the listed form is one global group, and an empty
  input still emits that one row: `count` is zero, `Sum`/`Min`/`Max` are null, and
  `Distinct`/`Present` are zero (`GroupList.scala:8-10`, `:28-29`; `WideGroupList.scala:8-11`;
  `ColumnGroup.scala:60-63`). A key whose measures are all null is not dropped.
- `Sum` of a decimal skips nulls, is null when no value was present, keeps the source scale, and
  refuses a 19th digit; decimal `Min`/`Max` keep the source precision and scale and are null
  when nothing was present (`GroupList.scala:12-15`; `GroupList.scala:236-244`).

## Related aggregates

| API | Kind | Behavior | Source |
| --- | --- | --- | --- |
| `groupDistinct(key, measure, distinct)` and `groupDistinct(key, key2, measure, distinct)` | Transformation | Appends `Measure.Distinct(distinct)` after the classic bundle; the distinct column may differ from the measure. A null key folds into its own group; null distinct values are skipped; an empty string counts; `distinct` must be `Int32`, `Int64`, `Utf8`, `Date`, or `Timestamp` for this helper | `DistCollection.scala:133-154`; `GroupPlan.scala:20-32`, `:120-140`; `WideAggregate.scala:68-73` |
| `groupSum(key, measure, sum2, distinct)` | Transformation | Emits the key, count, sum, min, and max of `measure`, then the sum of a second `Int32`/`Int64` column, then an exact distinct count of `distinct`; `sum2` must differ from `measure`, and the key, measure, and second sum must all be int or long | `DistCollection.scala:178-184`; `GroupPlan.scala:50-68` |
| `groupStringMin(key, measure, textMin)` / `groupStringMin(key, measure, textMin, distinct)` | Transformation | Keeps count, min, and max for a string measure and appends the minimum of one other string (`min2`), optionally followed by an exact distinct count; a null string is skipped | `DistCollection.scala:156-176`; `GroupPlan.scala:34-48`; `WideAggregate.scala:41-54`, `:111-126` |
| `countDistinctColumn(ordinal)` | Action returning `Long` | Exact distinct count of one `Int32`, `Int64`, `Utf8`, `Date`, or `Timestamp` column; nulls are skipped, an empty string counts, empty input and an all-null column return zero; this does not spill; any other kind fails with `distinct of <kind> is not supported` | `DistCollection.scala:116-129`; `WideDistinctCount.scala:7-20`; `DefaultExecutionService.scala:539-568` |
| `sumLongColumn(ordinal)` | Action returning `Long` | Sums one `Int64` column; a null slot contributes nothing; the total wraps; a columnar plan adds the finished column without decoding rows | `DistCollection.scala:201-206`; `DefaultExecutionService.scala:497-517` |
| `minIntColumn` / `maxIntColumn` / `minLongColumn` / `maxLongColumn` | Actions returning the column's number kind | Minimum or maximum of one numeric column; null slots are skipped; an empty column or a column of only nulls returns zero; a columnar plan reads that column and does not decode rows | `DistCollection.scala:208-225`; `DefaultExecutionService.scala:519-537`; `WideExtremum.scala:7-42` |

`groupedSum` on `(Int, Int)` pairs and typed `groupByKey`/`reduceByKey` are covered in
[KEYED-OPERATIONS.md](KEYED-OPERATIONS.md); SQL `GROUP BY`, `HAVING`, and the aggregate function
catalog are covered in [SQL-REFERENCE.md](SQL-REFERENCE.md) (`:199-233`).

## Result order, partitions, and spill

Keyed groups do not sort globally. `ColumnGroup.run` hashes key columns into buckets using the
`HashExchange` bucket rule (`ColumnGroup.scala:78-96`) and folds each bucket; a keyed group emits
one partition per `defaultShufflePartitions` bucket, including empty buckets, while a global group
(empty key list) stays one partition (`ColumnGroup.scala:6-11`, `:60-76`). The classic
`WideGroup` explicitly does not make output order a contract (`WideGroup.scala:17-18`); the list
fold emits first-seen key order (`WideGroupList.scala:8-12`; `GroupList.scala:3-17`), which is
first-seen only inside its partition (`PhysicalOp.scala:220-221`, `:232-235`). Do not rely on a
cross-partition key order or on a sorted order.

Spill is opt-in and off by default: `spillEnabled` defaults to `false` and `spillBudgetBytes`
defaults to 64 MiB (`ScarletConf.scala:73`, `:106`). `ColumnSpill.group` estimates retained bytes
from rows and width; with spill off or an estimate at or under the query's budget it runs the
in-memory fold under a memory reservation and writes nothing (`ColumnSpill.scala:22-31`). Over
budget it decodes the bucket to numbered rows and calls `WideGroupSpill.fold`
(`ColumnSpill.scala:32-42`). `WideGroupSpill` then splits a keyed bucket per morsel through
`HashExchange` into spill files, folds pieces, and re-splits an over-budget piece up to depth 8;
a single hot key is stream-folded when its measures are mergeable, otherwise refused with
`SpillHotKeyException` (`WideGroupSpill.scala:8-17`, `:44-55`, `:195-243`). A global group is
written as one multi-batch file and its partial rows are merged; `Distinct` partials cannot be
merged across pieces (`WideGroupSpill.scala:15-17`, `:44-55`, `:434-485`). Stores are opened with
`SpillStore.withSpill` and job-tagged (`WideGroupSpill.scala:16-17`, `:67-70`); the spill output is
encoded after sorting by the numbered first-seen index (`ColumnSpill.scala:103-113`;
`WideGroupSpill.scala:452-461`).

## Example

Complete Scala program outside `com.ewoodbury.scarlet`; it groups wide rows with
`groupColumns(keys, measures)` using `Sum`, `Min`, `Max`, `Distinct`, and `Present`. Compile and
run against the built modules (JDK 17); the actual output follows.

```scala
package example159

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.{Cell, ColumnField, Measure, WideInput}

object AggregationExample:
  def main(args: Array[String]): Unit =
    val orders = DistCollection.ofColumns(
      Vector(
        WideInput.strings("customer", Array("ada", "ada", "grace", "grace", "linus")),
        WideInput.nullableInts(
          "amount",
          Array(10, 20, 0, 15, 0),
          Array(true, true, false, true, false),
        ),
        WideInput.nullableStrings(
          "sku",
          Array("a", "b", "a", "c", ""),
          Array(true, true, true, true, false),
        ),
      ),
      2,
    )
    val grouped = orders.groupColumns(
      Vector(0),
      Vector(
        Measure.Sum(1),
        Measure.Min(1),
        Measure.Max(1),
        Measure.Distinct(2),
        Measure.Present(1),
      ),
    )
    val rows = grouped.collect().toVector.sortBy { row =>
      row.cells.headOption match
        case Some(Cell.Utf8(value)) => value
        case _ => ""
    }
    val fields: Vector[ColumnField] =
      rows.headOption.map(_.fields).getOrElse(Vector.empty[ColumnField])
    println(fields.map(_.name).mkString(" | "))
    rows.foreach(row => println(row.cells.map(render).mkString(" | ")))
    println(s"rows=${rows.size}")

  private def render(cell: Cell): String = cell match
    case Cell.Null => "null"
    case Cell.Int32(value) => s"$value"
    case Cell.Int64(value) => s"$value"
    case Cell.Float64(value) => s"$value"
    case Cell.Float32(value) => s"$value"
    case Cell.Bool(value) => s"$value"
    case Cell.Utf8(value) => value
    case Cell.Date(days) => s"date:$days"
    case Cell.Timestamp(micros) => s"timestamp:$micros"
    case Cell.Decimal(_, _, value) => s"$value"
```

Actual output:

```text
customer | count | sum | min | max | distinct | present
ada | 2 | 30 | 10 | 20 | 2 | 2
grace | 2 | 15 | 15 | 15 | 2 | 1
linus | 1 | null | null | null | 0 | 0
rows=3
```
