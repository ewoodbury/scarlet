# Sort and limit

`sortColumn`, the typed `sortBy*` plans, `limitColumns`, and the actions `take` and `first`.
Checked on `origin/main` (`8b60b151`). The method rows are in
[DISTCOLLECTION-API.md](DISTCOLLECTION-API.md). `ORDER BY` and `LIMIT` are in
[SQL-REFERENCE.md](SQL-REFERENCE.md). Spill budgets are in
[SPILL-AND-NULLS.md](SPILL-AND-NULLS.md).

## sortColumn

`sortColumn(ordinal, descending, second = None)` sorts one wide column, then an optional second
(`DistCollectionSorts.scala:12-25`). The plan must already know its fields. Otherwise the call
throws `IllegalArgumentException("sort needs a wide schema")` (`:16`). `acceptSort` (`:27-34`)
refuses an ordinal past the width with `column $ordinal outside width ${fields.size}` (`:29`).
The only accepted kinds are `Int32`, `Int64`, and `Utf8`. Anything else throws
`sort column ${field.name} is $other` (`:34`), naming the field. `Float64`, `Decimal`, `Bool`,
and `Float32` take that path. They never reach the kernel.

The optional second key is always ascending. The stored keys are
`SortKey(ordinal, descending)` and, when `second` is set, `SortKey(next, false)` (`:20-22`).
There is no flag for a descending second key on this method. One key stores only the first.
The plan is `Rel.Sort` wrapped by `WideRel.map` (`:23-24`). The kind stays unset
(`Rel.scala:60`). That is a wide column sort, not a typed `SortKind`.

A null sorts after every present value, in both directions, and stays null
(`SortKey.scala:4-5`, `WideOrder.scala:8-10`). `placed` returns the present side first, and
flips the comparison only when both sides are present (`WideOrder.scala:559-568`). A null does
not order as zero or as `""`.

Ties keep input order. The comparison sort breaks a tie by the input index, and a descending
key does not reverse that index (`WideOrder.scala:12-13`, `:463-469`). A string key uses
`TextRule.compare`, which is `String.compareTo` (`TextRule.scala:41`), not dictionary code
order (`WideOrder.scala:13-15`). The result is one batch and one partition
(`ColumnSort.scala:7-14`, `PhysicalOp.scala:243-248`).

`WideOrder` itself also accepts `Float64` and `Decimal` (`WideOrder.scala:606-612`). A refusal
there says `sort column $ordinal is $other`, with the ordinal, not the field name.
`sortColumn` has already refused those kinds.

## What a wide sort runs

A `Rel.Sort` whose kind is set does not lower as a wide column tree
(`PhysicalPlanner.scala:150`). A kindless sort lowers to `PhysicalOp.WideSort` when every key
is in range and the kind is `Int32`, `Int64`, `Float64`, `Utf8`, or `Decimal`
(`:151-153`, `:455-459`, `:481-488`). The executor compiles that node to `Piece.Sort`
(`Executor.scala:368-369`). `ColumnSort.run` sorts the gathered batches with `WideOrder.sort`
(`ColumnSort.scala:17-33`).

A `limitColumns` directly above that sort asks only for the first `skip + count` rows when
`count.toLong + skip` is below `Int.MaxValue`. `Executor.topped` rewrites `Sort` then `Limit`
into `Top(keys, count + skip)` and then the same `Limit` (`Executor.scala:583-591`).
`ColumnSort.top` keeps a bounded heap of that many rows (`ColumnSort.scala:41-57`). When that
count already covers every row, or the key estimate would spill, `top` is the full sort. The
`Limit` then drops `skip` and keeps `count` (`Executor.scala:649-652`, `WideOrder.scala:271-288`).
`WideOrder.top` uses the same compare, input index last, so a tie still keeps input order
(`:65-84`). A count that covers every row is `sort`. A negative count throws
`limit must not be negative` (`:79`).

`limitColumns` with no sort does not order. `WideOrder.limit` copies a slice of the child
order (`:271-288`).

## Typed sorts and sortBy

Each typed method stores `TypedSort.plan` (`TypedSort.scala:12-16`): `Rel.Sort` of
`Rel.ElemScan` with an empty key list and `Some(kind)`. The child plan is the rel source.
There is no second plan node. Wide SQL sorts leave the kind unset (`SortKind.scala:3-6`).
Generic `sortBy` does not use this. It stores `Plan.SortByOp` (`DistCollectionSorts.scala:41-42`,
`Plan.scala:170`) and stays on the row path.

| Method | Kind | Order |
| --- | --- | --- |
| `sortByIntKey` | `IntKey` (`:60-61`) | key ascending |
| `sortByIntValueDesc` | `IntValueDesc` (`:77-78`) | value descending, then key ascending |
| `sortByLongKey` | `LongKey` (`:97-98`) | key ascending |
| `sortByStringKey` | `StringKey` (`:116-117`) | key ascending, `String.compareTo` |
| `sortByLongValueDesc` | `LongValueDesc` (`:128-129`) | value descending, then key ascending |
| `sortByStringValueDesc` | `StringValueDesc` (`:141-142`) | value descending, then key ascending |
| `sortByIntLongKey` | `IntLongKey` (`:149-150`) | int key ascending |
| `sortByIntLongValueDesc` | `IntLongValueDesc` (`:157-158`) | long desc, then int key |

A null int or long orders as zero and stays null. A null string key orders as `""` and stays
null. On `sortByIntLongKey` a null long stays null and does not order as zero (`:145-146`).
On `sortByStringValueDesc` a null value orders as zero (`:138-139`). That zero / empty rule is
the typed pair rule. It is not the wide `sortColumn` rule above.
`sortByIntKey` matches `sortBy(_._1)` and is not a null-safe ordering (`:53-54`). The same
sentence is on `sortByLongKey` (`:91-92`). `sortByStringKey` matches
`sortBy(pair => if (pair._1 == null) "" else pair._1)` (`:109-110`). Ties keep input order on
the value-desc forms and on `sortByStringKey` (`:75`, `:109`, `:126`, `:139`, `SortForm.scala:96`).

A scan of that pair type lowers, and so does the short filter, project, or map stack named in
each scaladoc (`:47-52`, `:67-73`, `:84-90`, `:104-108`, `:123-126`, `:135-138`, `:145-146`,
`:153-155`). A second map stays on the row path. The longer scaladocs also leave an aggregate
or a join there. Those scaladocs say the map function is not read. A null input is not passed
to `mapIntKey`, `mapValues`, or a key predicate (`:50-52`, `:70-71`).

`sortByIntKey`, `sortByLongKey`, and `sortByStringKey` spill a survivor index when the input is
over the budget and spill is on. Dropped rows are not written. At or under the budget, and
whenever spill is off, the in-memory split writes nothing (`:56-58`, `:92-95`, `:110-114`).
A dense long or string input still writes one sorted run per partition and merges `spillFanIn`
runs at a time. One input partition stays in memory.

Generic `sortBy` range-partitions, then sorts inside each partition with Scala `sortBy`
(`SortStages.scala:59-75`, `StageBuilderParts.scala:187-188`, `Stage.scala:216-225`).
Concatenating those partitions is the global order (`StageExecutor.scala:248-250`). The width
is `defaultShufflePartitions` (`SortStages.scala:75`). The caller's `Ordering` decides ties and
nulls. This is not wide nulls-last.

## take, first, and IntTopN

`take(n)` is an action. It runs the plan and returns `List[A]`
(`DistCollectionActions.scala:137-138`). `first()` is `take(1)`. An empty collection throws
`NoSuchElementException("Collection is empty")` (`:143-144`).

Only `sortByIntValueDesc` has a bounded top-N for `take`. When `n` is below the live row count,
`take` is a heap of `n` (`DistCollectionSorts.scala:71-73`, `SortForm.scala:29-31`,
`RunAction.scala:91-101`, `RunSort.scala:12-22`). When `n` covers every live row, `take` is the
full sort. The other typed sorts decode a prefix of that full order (`RunAction.scala:84-90`).
`SortByLongValueDesc` says so (`SortForm.scala:70`). `SortByIntLongValueDesc` is not a separate
heap (`SortForm.scala:98`).

`IntTopN` is that int-pair path, not a wide-row top-N. It orders by effective value descending,
then effective key ascending. A null orders as zero and stays null. A tie keeps the earlier
source batch, then the smaller row id (`IntTopN.scala:7-12`). `Some(n)` with `n` below the row
count calls `WideOrder.top`; otherwise it is the full sort (`:157-178`). A null is not ranked
on the present-only heap (`:112-127`). The caller then sorts a copy that reads nulls as zero.
`takeOwned` refuses a negative limit with `top-N limit must be non-negative, got $limit`
(`:64`). More than `Int.MaxValue` rows throws `int top-N input reached $total rows` (`:164`).

## limitColumns

`limitColumns(count)` is `limitColumns(count, 0)` (`DistCollection.scala:188-189`). The
two-argument form drops `skip` rows, then keeps `count`, in the child order (`:191-197`). It stores
`Rel.Limit` (`:195-196`). It is a transformation, not `take`. A negative count throws
`limit must not be negative` (`:193`). A negative skip throws `offset must not be negative`
(`:194`). The parameter is `skip`; the message says offset. `PhysicalOp.WideLimit` is that
slice, one partition, no sort of its own (`PhysicalOp.scala:250-254`). A negative count or
skip does not lower (`PhysicalPlanner.scala:461-463`). The row rel runner refuses with
`limit is negative` (`:292-293`) and then slices `rows.slice(skip, end)` (`:295-298`).

Put `sortColumn` first when the limit should see sorted rows. The fusion above keeps
`skip + count` sorted rows, then drops `skip`.

## SQL

`SqlFinish` orders, then projects, then limits (`SqlFinish.scala:15-24`, `:27-42`). The statement
matrix and the select-shape rules are in [SQL-REFERENCE.md](SQL-REFERENCE.md) (lines 102,
104-105, 142-153, and 491). This section is only how that finish reaches the methods above.

Sortable SQL kinds are `Int32`, `Int64`, `Float64`, `Utf8`, and `Decimal` (`:133-137`). `Bool`
and `Float32` are not. `NULLS` ordering and MySQL `WITH ROLLUP` name the element (`:87-88`).

`applySort` (`:167-188`) calls `sortColumn` for one key, and for two keys when the second is
ascending. Two keys with a descending second key do not call `sortColumn`: the second key of
`sortColumn` cannot descend, so this stores `Rel.Sort` from the pairs. Three or more keys, or a
`Float64` or `Decimal` key, store that same `Rel.Sort`. An empty key list throws
`ScarletFailure.classified("sort needs a key")` (`:188`).

`limit` (`:204-215`) uses `limitColumns(count)` when `skip` is 0, and `limitColumns(count, skip)`
otherwise. `LIMIT` and `FETCH` together name the fetch node. `LIMIT ALL` and `LIMIT NULL` with
no fetch and no skip return the rows (`:237-241`). `WITH TIES` is refused (`:217-219`). A
negative count or offset throws `limit must not be negative` or `offset must not be negative`
(`:248-261`). A count above `Int.MaxValue`, a `LIMIT` with a `BY` list, or an offset written
both as plain `OFFSET` and inside `LIMIT` names the node (`:225-235`, `:243-246`, `:258`).

## Spill

`spillEnabled` defaults to false (`ScarletConf.scala:73`). `WideOrderSpill` leaves the
in-memory gather sort in place and writes nothing when spill is off, or when the estimate is
at or under the budget (`WideOrderSpill.scala:8-16`, `:36-37`). Over the budget with spill on,
each child partition is sorted as one or more runs, sliced when a partition itself exceeds the
budget, written through `SpillStore`, and merged `spillFanIn` files at a time. Ties break by
the gather index, so the order matches concatenating the child partitions and then sorting
stably (`:14-16`). `ColumnSort.run` asks `ColumnSpill.sort`, which calls that helper only when
the estimate should spill (`ColumnSpill.scala:44-52`). The default path is `WideOrder.sort`
and writes nothing. The budget and delete-on-exit rules are in
[SPILL-AND-NULLS.md](SPILL-AND-NULLS.md) (`:61-62`).

## Example

This program lives outside the repository. It sorts `dept` ascending and `name` ascending, then
keeps three rows after skipping two. A one-key descending sort is printed beside it. Absent
cells are `Cell.Null`. The second key has no descending flag: `sortColumn` stores it ascending.

```scala
import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.WideInput

object SortLimitExample:
  def main(args: Array[String]): Unit =
    val rows = DistCollection.ofColumns(
      Vector(
        WideInput.nullableInts(
          "dept",
          Array(2, 1, 2, 1, 0, 1, 2),
          Array(true, true, true, true, false, true, true),
        ),
        WideInput.nullableStrings(
          "name",
          Array("b", "c", "a", "", "m", "a", ""),
          Array(true, true, true, false, true, true, false),
        ),
      ),
      1,
    )
    show("two keys", rows.sortColumn(0, false, Some(1)))
    show("skip 2 keep 3", rows.sortColumn(0, false, Some(1)).limitColumns(3, 2))
    show("dept descending", rows.sortColumn(0, true))

  private def show(label: String, rows: DistCollection[com.ewoodbury.scarlet.core.WideRow]): Unit =
    println(label)
    rows.collect().foreach(row => println(row.cells.mkString(",")))
```

```
two keys
Int32(1),Utf8(a)
Int32(1),Utf8(c)
Int32(1),Null
Int32(2),Utf8(a)
Int32(2),Utf8(b)
Int32(2),Null
Null,Utf8(m)
skip 2 keep 3
Int32(1),Null
Int32(2),Utf8(a)
Int32(2),Utf8(b)
dept descending
Int32(2),Utf8(b)
Int32(2),Utf8(a)
Int32(2),Null
Int32(1),Utf8(c)
Int32(1),Null
Int32(1),Utf8(a)
Null,Utf8(m)
```

`dept` 1 then 2, then the null department. Inside a department, `a` then `c` or `b`, then a
null name. The descending sort still puts the null department last. Equal departments keep
input order: `b` before `a` before null for department 2, and `c` before null before `a` for
department 1. Skipping two of the two-key order drops both `dept` 1 names that are present and
keeps the null name, then `a` and `b` of department 2.
