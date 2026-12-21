# Filters

`filter`, `filterColumn`, `filterStringIn`, `filterKeys`, `filterValues`,
`filterJoinKey`, `filterJoinLeft`, and `filterJoinRight`. Checked on `origin/main`
(`0b0db22b`). Method rows are in [DISTCOLLECTION-API.md](DISTCOLLECTION-API.md).
The compare set, NaN, and column kinds are in [COLUMN-KINDS.md](COLUMN-KINDS.md).
`WHERE` is in [SQL-REFERENCE.md](SQL-REFERENCE.md).

## filter

`filter(p)` is lazy and does not check a kind at the call (`DistCollection.scala:38-39`).
`ElemChain.filter` stores `Rel.FilterOpaque` when the element kind declares a specialized
predicate (`ElemChain.scala:28-35`). Any other predicate is `Plan.FilterOp`.

The columnar planner admits that filter for one `Int32`, `Int64`, `Float64`, `Float32`,
`Utf8`, or `Bool` column, for an int pair, a long pair, or a string key with an int value,
and for three int columns only when the operator is a whole-row filter
(`PlanNarrow.scala:568-594`). A dictionary string filter splits an element pipeline
(`:447-448`, `:471-474`). A plan that does not ask `KernelChoice.Filter` stays on the row
stage, which runs the closure (`Operation.scala:187`).

## filterColumn

`filterColumn(ordinal, compare)` wraps `Rel.Filter` (`DistCollection.scala:45-50`). The
call does not throw when `allows` is false. The comment says a null in that column is
dropped, and a compare the closed set does not name stays on the row path (`:41-44`).

The planner builds `PhysicalOp.WideFilter` only when the child fields name the ordinal and
`compare.allows(field.kind)` (`PhysicalPlanner.scala:370-378`). Otherwise the row fallback
keeps a row when `row.cells.lift(column).exists(compare.matches)` (`:248-254`). `matches`
returns false for `Cell.Null` and swallows `IllegalArgumentException` (`WideSchema.scala:161-165`),
so a missing ordinal or a present cell of another kind drops the row. `keep` still throws
`$this does not apply to $cell` for that present cell (`:153-155`, `:230-231`).

`WideBatch.filter` requires `allows` and throws `$compare does not apply to $kind column
$ordinal` when it does not (`WideBatch.scala:31-36`). An ordinal past the batch width throws
`column $ordinal outside width $n` (`:138-142`). The arms are the narrow pipeline for
`Int32`, `Int64`, `Float64`, and `Bool` scalars (`:47-52`), `WideDecimal.filter` for a
decimal scalar (`:53-54`), dictionary codes for `Utf8` `Eq` and `Ne` (`:55-58`), the
dictionary string for `Utf8` order and `LIKE` (`:59-60`, `:215-221`), `ColumnCompare.keep`
for a `Float32` scalar (`:61-62`), `WideMembers.filterDate` for a `Date` scalar
(`:63-64`), `WideMembers.filterTimestamp` for a `Timestamp` scalar (`:65-66`), and
`WideMembers.filter` for list equality, including `Dates` and `Timestamps` (`:67-68`).
Any other pair throws `no columnar compare for $kind column $ordinal` (`:69-70`). The narrow
pipeline skips its kernel when `keepsAbsent` is true (`NarrowPipeline.scala:372-377`).

A null string literal is refused at construction with `a string literal must not be null`
(`WideSchema.scala:86-91`, `:99-100`). A decimal literal that does not fit throws
`decimal value does not fit precision $precision` (`:99-100`).

## Nulls and NaN

A null in the predicate column is dropped and the predicate is not called, except the
absence compare (`WideBatch.scala:7-12`). A null in another column stays null. The absence
compare is `Ne` of `Bool(false)` on any kind other than `Bool`: `allows` is true
(`WideSchema.scala:137`) and `keepsAbsent` is true (`:144-147`). `AbsentFilter.keep` gathers
only the rows whose predicate column is invalid (`AbsentFilter.scala:14-24`, `:39`). A
present value does not pass. On a known schema this is the path `filterColumn` takes, so
the null is kept. The row fallback's `matches` still returns false for `Cell.Null`, which
is why a compare that does not lower drops that null instead.

`Float32` returns false for every numeric operator, including `Ne`, when either side is
NaN (`WideSchema.scala:233-236`). A `Float32` list `Eq` also rejects a NaN cell
(`:207-208`). `Float64` uses the raw operators (`:180-189`), so `NaN != x` is true and the
other `NaN` compares are false. A `Float64` list uses `contains`, which is the same `==`.
[COLUMN-KINDS.md](COLUMN-KINDS.md) records the same split.

## Date and timestamp

`Date` and `Timestamp` compare against a literal of the same kind since #1023. The
`ColumnCompare` comment still says both kinds sit outside the compare set
(`WideSchema.scala:17-20`), but `allows` accepts `Gt`, `Ge`, `Lt`, `Le`, `Eq`, and `Ne`
of a `Date` literal on a `Date` column and of a `Timestamp` literal on a `Timestamp`
column (`:132-134`), and `Eq` of a `Dates` or `Timestamps` list (`:135-136`). `Like` and
`Unlike` are not numeric (`:247-249`), so `allows` is false for them. The comparison is
signed order of the stored day count or microsecond count (`:221-229`). The literals are
`ColumnLiteral.Date`, `Timestamp`, `Dates`, and `Timestamps` (`:66-67`, `:74-75`).

A legal temporal compare lowers to `WideMembers.filterDate` or
`WideMembers.filterTimestamp`, and a list to `WideMembers.filter` (`WideBatch.scala:63-68`).
A null in the predicate column is dropped. The absence compare is legal on both kinds
(`WideSchema.scala:137`) and keeps the null rows.

A literal of another kind, such as an `Int32` literal on a `Date` column, is not allowed.
`filterColumn` does not throw; the row fallback keeps a row only when `matches` is true,
and `matches` is false when the literal does not apply, so every row is dropped. SQL does
bind a date-shaped or timestamp-shaped literal beside a `Date` or `Timestamp` column
(`SqlPred.typedTemporal`, `SqlPred.scala:288-298`; `SqlDate.literal`, `SqlDate.scala:30-35`),
and the compare stays in that kind. A date literal beside a `Date` column is a day count and
beside a `Timestamp` column midnight microseconds; a timestamp literal beside a `Timestamp`
column is its microseconds (`SqlDate.scala:64-70`, `:76-85`). So `select k from events where
d > '1970-01-02'` runs and drops the null-date row. A numeric literal beside a temporal column
is left to the old path, which refuses it with `Date is not supported` or
`Timestamp is not supported` (`SqlExpr.scala:259`).
A timestamp literal beside a `Date` column is not bound as a date literal, so the compare spans
kinds and is refused with `$expr does not apply to $kinds`, for example
`Compare(Gt,1,3) does not apply to [Int32,Date,Timestamp,Int64]`
(`ColumnExpr.scala:249-256`). `IS NULL` on a `Date` column still works.

## filterStringIn

`filterStringIn(values*)` keeps strings contained in the list (`DistCollection.scala:227-239`).
It always stores `Plan.FilterOp` and a `DictionaryStringPredicate`. `apply` is
`membership.contains` (`DistCollectionPredicates.scala:8-15`). The class does not reject a
null. The planner reads `literals` and does not call `apply`. It recognizes a list of one
to eight non-null strings (`PlanNarrow.scala:306-322`) and builds `Utf8Literals`, which
filters dictionary codes (`PredicatePlan.scala:385-387`, `:95-96`,
`ColumnKernel.scala:176-180`). An empty list, a list longer than eight, or a list that
contains null stays on that scalar `contains` path (`DistCollection.scala:228-230`).

## filterKeys and filterValues

Both are lazy (`DistCollection.scala:360-370`). They store `Rel.FilterOpaque` with
`ColumnPick.Key` or `ColumnPick.Value` (`TypedKeyValue.scala:49-54`). There is no kind
check at the call. The wide planner returns no physical op for a picked opaque filter
(`PhysicalPlanner.scala:141`). The element planner lowers it through `PlanNarrow.slotFilter`
(`PhysicalPlanner.scala:621-622`) on an int pair, a long pair, or a string key with an int
value (`PlanNarrow.scala:582-586`). Three int columns are not a key or value slot
(`:571-572`, `:587`), so an unprojected join does not grow one. A refused layout stays on
the row stage (`Operation.scala:203-206`).

A lowered slot filter skips a null in the tested column and does not call the predicate
(`ColumnKernel.scala:533-536`). A null in the other column stays. A whole-row `filter` of
an int pair drops the row when either component is null and does not call the predicate
(`PairKernel.scala:6`, `:62-68`).

## Join column filters

`filterJoinKey`, `filterJoinLeft`, and `filterJoinRight` require `(Int, (Int, Int))`
(`DistCollection.scala:378-393`). Each stores `Plan.FilterOp` and an
`IntJoinTriplePredicate` for `Key`, `LeftValue`, or `RightValue` (`:395-408`). The row
`apply` unboxes the tuple and calls the `Int => Boolean` (`:402-407`).

The columnar planner maps those slots to `TripleKey`, `TripleLeftValue`, and
`TripleRightValue` (`PlanNarrow.scala:545-551`). `PredicatePlan` builds a `JoinColumn`
(`PredicatePlan.scala:445-449`). `applyAtom` first calls `presentStoredZeros`, which marks
each stored `0` present and keeps an absence bitmap (`ColumnBatches.scala:207-216`,
`PredicatePlan.scala:78-82`). A null that is not an `Int32` throws
`triple slot filter expected an Int32 null, found $logicalType`
(`ColumnBatches.scala:231-232`). `PairKernel.filterTriple` then requires every component
present and throws `requirement failed: null Int32 join value at row $row` when a clear
bit remains (`PairKernel.scala:96-97`, `:354`). The predicate runs on the stored int,
including a stored `0`.

A general `filter` of the same tuple is a whole-row filter. On an inner triple,
`filterTripleRow` drops a null component and does not call the predicate
(`PairKernel.scala:123-125`, `:147-151`, `PhysicalOp.scala:148-156`). An outer batch that
reaches `FilterChain` throws `columnar filter does not support an outer-join batch`
(`FilterChain.scala:74-78`, `PredicatePlan.scala:537-539`). The planner catches
`ColumnarFallback` as a row fallback; this `IllegalStateException` is not one.

The method comment says an int inner join drops a null component without calling the
predicate, and that an outer join stays on the row path (`DistCollection.scala:375-376`).
The kernel above is what a lowered slot filter runs.

## WHERE

`SqlPred.predicate` binds the clause (`SqlPred.scala:21-30`). `AND` is two filters. `OR`
and `NOT` build a boolean column and filter it with `Eq` of `true`. A comparison, `LIKE`,
or `BETWEEN` that names one column and a literal becomes `Frame.filter`, which calls
`filterColumn` only when `allows` is true and otherwise throws `$op on $kind is not
supported` (`SqlConvert.scala:748-752`, `SqlPred.scala:164-172`). `IS NULL` and
`IS NOT NULL` are a bool that is never null, then the same `Eq true` filter
(`SqlPred.scala:14-17`, `:75-77`). The shapes are listed in
[SQL-REFERENCE.md](SQL-REFERENCE.md).

## Example

This program lives outside the repository. `filterColumn` keeps `n > 1` and drops the null
`n`. The null `label` on a kept row stays null. `filterStringIn` keeps `ab` and `cd`.

```scala
import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.ColumnCompare
import com.ewoodbury.scarlet.core.ColumnLiteral
import com.ewoodbury.scarlet.core.CompareOp
import com.ewoodbury.scarlet.core.WideInput

object FiltersExample:
  def main(args: Array[String]): Unit =
    val rows = DistCollection.ofColumns(
      Vector(
        WideInput.nullableInts("n", Array(2, 0, 5, 1), Array(true, false, true, true)),
        WideInput.nullableStrings(
          "label",
          Array("ab", "cd", "ef", "zz"),
          Array(true, true, false, true),
        ),
      ),
      1,
    )
    val big = rows.filterColumn(0, ColumnCompare(CompareOp.Gt, ColumnLiteral.Int32(1)))
    big.collect().foreach(row => println(row.cells.mkString(",")))
    val labels = DistCollection.ofStrings(Array("ab", "zz", "cd"), 1).filterStringIn("ab", "cd")
    labels.collect().foreach(println)
```

```
Int32(2),Utf8(ab)
Int32(5),Null
ab
cd
```
