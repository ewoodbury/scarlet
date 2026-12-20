# Set operations

`distinct`, `union`, `intersect`, and `except` on `DistCollection`. Checked on
`origin/main` (`8b60b151`). The method row is in
[DISTCOLLECTION-API.md](DISTCOLLECTION-API.md). Null keys in joins and groups are in
[SPILL-AND-NULLS.md](SPILL-AND-NULLS.md). The SQL surface is the "Set operations" section
of [SQL-REFERENCE.md](SQL-REFERENCE.md).

## distinct

`distinct()` returns one copy of each element. A value that appears in two partitions is
kept once. The call is lazy (`DistCollection.scala:254-259`). The plan is `Rel.Distinct`
(`TypedDistinct.scala:20-27`). A wide column child keeps its rel (`:35-40`). A child that
is not a wide column tree stores `Rel.ElemScan` and the child plan as its one source.
There is no second plan node (`TypedDistinct.scala:3-10`).

| Input | What runs | Equality |
| --- | --- | --- |
| Wide rows | `PhysicalOp.WideDistinct`, then one partition (`ColumnDistinct.scala:7-16`) | Whole row. Two absent cells in one column match. A later duplicate is dropped. Order is the first time each tuple appeared (`WideUnique.scala:3-7`, `:338-366`) |
| Int, long, double, float, or string | `Dedupe(Exchange(scan))` (`PlanSort.scala:615-621`, `:634-637`) | One null. Double and float collapse `-0.0` with `0.0` and keep every `NaN` (`DistinctKernel.scala:69-75`, `:149-153`, `Float32Distinct.scala:3-7`, `:55-57`) |
| Bool, a pair, or columnar execution off | Hash-shuffle by the element, then `iterator.distinct` in each shuffle partition (`DistinctStages.scala:7-10`, `Stage.scala:62-70`) | Scala `==`. A null string and a null pair key are each one value |

The shuffle width is `ScarletConf.defaultShufflePartitions`, which defaults to 4
(`ScarletConf.scala:11`, `DistinctStages.scala:24`). An upstream hash partitioning does
not skip that shuffle: element hash is not pair-key hash (`DistinctStages.scala:8-10`).
Wide distinct does not spill (`ColumnDistinct.scala:9`).

## union, intersect, and except

`union(other)` returns the elements of both collections and keeps duplicates
(`DistCollection.scala:261-266`). It is bag union, the same node SQL uses for `UNION ALL`.
`intersect(other, all = false)` returns left rows that also appear in `other`. Distinct
keeps the first left copy; `all` keeps one left copy per matching right copy
(`:268-274`). `except(other, all = false)` returns left rows that do not appear in
`other`. Distinct keeps the first such copy; `all` subtracts multiplicities (`:276-282`).
A right-only row never appears. All three are lazy.

The plan is `Rel.Union`, `Rel.Intersect`, or `Rel.Except` (`Rel.scala:62-65`,
`TypedSet.scala:20-49`). A wide column tree on both sides keeps those rels. Any other
pair, including one wide side and one typed side, stores the same kindless node over two
`Rel.ElemScan` placeholders and keeps the original plans as sources
(`TypedSet.scala:54-75`).

A wide union lowers to `PhysicalOp.Union` only when `Schema.same` holds
(`PhysicalPlanner.scala:180-188`, `:476-479`). Otherwise the row fallback throws
`Union could not be lowered onto Executor` (`:507-509`). `Schema.same` requires the
same names and the same kind at every ordinal, including decimal precision and scale
(`Schema.scala:7-9`, `:21-24`, `:33-37`). Wide intersect and except lower when both
sides are column trees with a known schema (`PlanSort.scala:654-668`). The result
schema is known only when those schemas agree (`WideLowering.scala:32`, `:59-66`).
They publish one partition and do not spill (`ColumnSetOp.scala:6-12`, `:44`).

A typed union lowers to `PhysicalOp.Union` when both children share a kind
`ColumnsConcat` can append and the binder tags that kind `Union`
(`PlanSort.scala:512-525`, `:581-602`). Wide column trees use the schema check above
(`:536-547`). The executor appends the left partitions, then the right
(`Executor.scala:679-684`). A typed intersect or except lowers only when both children
are wide column trees (`PlanSort.scala:654-665`). Otherwise `rowSet` runs: one partition,
left encounter order, `HashSet` for distinct and a count map for `all`
(`DefaultExecutionService.scala:213-229`, `:279-320`).

## Nulls and decimals

A null cell compares equal to a null cell in the same column, on both the wide kernel
and the typed path (`WideUnique.scala:349-350`, `DistCollection.scala:270-278`). A null
and a present value do not match. The stored zero in a null slot is not the value.

Wide equality is per column, then the whole row (`WideUnique.scala:296-310`). Present
ints, longs, and bools use `==`. Text compares the decoded strings. Float and double
compare `floatToIntBits` and `doubleToLongBits` (`:326-332`, `:355-360`), so a wide row
keeps `-0.0` distinct from `0.0` and collapses only NaNs that share a bit pattern. That
is not the single-column `DistinctKernel` rule above.

A decimal column has one scale. Two present decimals match when the unscaled longs match
(`WideUnique.scala:364-365`). `Schema.sameKind` also requires the same precision and scale
(`Schema.scala:33-37`), so a set operation never sees two decimal columns of different
scales. `DecimalRules.canonical` drops trailing zeros and is the group-key identity
(`DecimalRules.scala:154-161`). Set equality does not call it. `1.20` at scale 2 and
`1.2` at scale 1 compare equal under `DecimalRules.compare` (`:149-152`) and still cannot
be set partners, because the kinds disagree.

## Order, partitions, and SQL

Wide distinct, intersect, and except return one partition in first-seen left order.
The typed union stage records no output partitioning (`StageBuilder.scala:394-404`).
A columnar union's distribution is unknown and its order tag is unsorted; the reported
width is the sum of the children (`PlanSort.scala:604-613`). The executor appends the
left partitions, then the right (`Executor.scala:679-684`). Typed distinct's distribution
is unknown at `defaultShufflePartitions` (`TestDistinct.scala:175-177`). Collect order of
a shuffled distinct is not a global encounter order.

SQL `UNION ALL` is `union`. SQL `UNION` is `union` then `distinct`, so the surviving copy
is the first one after the left arm is concatenated with the right. `INTERSECT [ALL]` and
`EXCEPT [ALL]` call `intersect` and `except` with `all` (`SqlUnion.scala:12-23`,
`:57-69`). Column kinds must match by ordinal, including decimal precision and scale.
Names come from the first arm. A different width is `union columns disagree`. A different
kind is `union column kinds disagree` (`SqlUnion.scala:113-127`). When the kinds match
and the names do not, the right arm is projected onto the left names (`:123-127`).
`ORDER BY` and `LIMIT` / `FETCH` over the set follow the plain-select rules in
[SQL-REFERENCE.md](SQL-REFERENCE.md).

## Example

The program below sits outside `com.ewoodbury.scarlet`. It runs wide `distinct`, `union`,
`intersect`, `except`, and both `all` forms, then the same calls on `Int`. It was
compiled and run on Homebrew JDK 17 against the built modules of this commit. A second
run printed the same lines.

```scala
import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.WideInput

object SetOperationsExample:
  def main(args: Array[String]): Unit =
    val left = DistCollection.ofColumns(
      Vector(
        WideInput.ints("id", Array(1, 2, 2, 3)),
        WideInput.nullableInts("note", Array(0, 10, 10, 0), Array(false, true, true, false)),
      ),
      1,
    )
    val right = DistCollection.ofColumns(
      Vector(
        WideInput.ints("id", Array(2, 3, 3)),
        WideInput.nullableInts("note", Array(10, 0, 4), Array(true, false, true)),
      ),
      1,
    )
    show("distinct", left.distinct())
    show("union", left.union(right))
    show("intersect", left.intersect(right))
    show("intersect all", left.intersect(right, all = true))
    show("except", left.except(right))
    show("except all", left.except(right, all = true))

    val nums = DistCollection(Seq(1, 2, 2, 3), 1)
    val other = DistCollection(Seq(2, 3, 3), 1)
    println("typed distinct " + nums.distinct().collect().mkString(","))
    println("typed union " + nums.union(other).collect().mkString(","))
    println("typed intersect " + nums.intersect(other).collect().mkString(","))
    println("typed intersect all " + nums.intersect(other, all = true).collect().mkString(","))
    println("typed except " + nums.except(other).collect().mkString(","))
    println("typed except all " + nums.except(other, all = true).collect().mkString(","))

  private def show(label: String, rows: DistCollection[com.ewoodbury.scarlet.core.WideRow]): Unit =
    println(label)
    rows.collect().foreach(row => println(row.cells.mkString(",")))
```

```
distinct
Int32(1),Null
Int32(2),Int32(10)
Int32(3),Null
union
Int32(1),Null
Int32(2),Int32(10)
Int32(2),Int32(10)
Int32(3),Null
Int32(2),Int32(10)
Int32(3),Null
Int32(3),Int32(4)
intersect
Int32(2),Int32(10)
Int32(3),Null
intersect all
Int32(2),Int32(10)
Int32(3),Null
except
Int32(1),Null
except all
Int32(1),Null
Int32(2),Int32(10)
typed distinct 1,2,3
typed union 1,2,2,3,2,3,3
typed intersect 2,3
typed intersect all 2,3
typed except 1
typed except all 1,2
```
