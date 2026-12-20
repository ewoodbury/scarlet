# Window operations

Wide-row windows on `DistCollection`. Checked on `origin/main` (`3137c983`). The method
row is in [DISTCOLLECTION-API.md](DISTCOLLECTION-API.md). Column kinds are in
[COLUMN-KINDS.md](COLUMN-KINDS.md). The SQL surface and its refusals are in the Windows
section of [SQL-REFERENCE.md](SQL-REFERENCE.md).

## The column API

`windowColumns` appends one result column per call. The three-argument form uses the
default frame (`DistCollection.scala:284-290`). The four-argument form takes that frame
(`:292-300`). Both need `A =:= WideRow`. The plan is `Rel.Window`
(`TypedWindow.scala:14-32`). A wide column child keeps its rel. A child that is not a
wide column tree stores `Rel.ElemScan` and the child plan as its one source. There is
no element window.

`partitions` are column ordinals of the child schema. They are the groups. `SortKey`
(`SortKey.scala:3-7`) is one order key: an ordinal and `descending`, which flips present
values. A null still sorts last.

`WindowFn` (`WindowFn.scala:16-27`) is the function. `WindowCall(fn, name)`
(`:81-82`) is one appended column, and `name` is that field. Calls are appended after
the input columns (`WideWindow.scala:737`, `WindowRows.scala:41`). An empty call list
throws `requirement failed: window needs a function` (`WideWindow.scala:30`).

| Function | Result kind | Lines |
| --- | --- | --- |
| `RowNumber`, `Rank`, `DenseRank`, `Count`, `CountStar` | `Int64`, and a rank is never null | `WindowFn.scala:43-47` |
| `Sum` | `Int64` for int or long, `Float64` for float or double, decimal at max precision and the input scale | `:66-70` |
| `Avg` | `Float64` for int, long, float, or double; decimal division when that kind exists | `:72-79` |
| `Lag`, `Lead`, `FirstValue`, `LastValue` | the source column's kind | `:50-53` |

An ordinal outside the schema fails at execution with `column N outside width W`
(`WideGroup.scala:786`). `WindowFn.outputKind`, which SQL calls when it binds a window,
throws `NAME column N outside width W` instead (`:58-64`). `sum`
of another kind throws `sum of KIND is not supported` (`:70`). `avg` of another kind
throws `avg of KIND is not supported` (`:79`).

`row_number` is the 1-based offset in the partition after the window order. `rank`
shares a number on a tie and then skips. `dense_rank` shares a number and does not
skip. `sum`, `count`, and `avg` use the whole partition when there is no order, and
otherwise RANGE unbounded preceding to the current row, peers included. A sum or
average is null when no value was present. `count(*)` counts rows. `count` of a column
counts non-null values. `lag` and `lead` read a literal offset in partition order,
default 1, and may name a literal default when that row is outside the partition.
`first_value` and `last_value` use the frame (`WindowFn.scala:3-14`).

## Frames

`WindowUnits` is `Rows` or `Range`. `WindowBound` is `UnboundedPreceding`,
`Preceding(count)`, `CurrentRow`, `Following(count)`, or `UnboundedFollowing`
(`WindowFrame.scala:10-21`).

The default with no order keys is the whole partition: RANGE from unbounded preceding
to unbounded following. The default with order keys is RANGE from unbounded preceding
to the current row (`:25-32`). Peers are rows whose order keys compare equal. A running
aggregate adds every peer before it writes the group, so each peer sees the whole peer
group (`WideWindow.scala:150-178`).

An explicit ROWS frame can use unbounded, the current row, or a literal N preceding or
following. `Preceding(n)` is `row - n` and `Following(n)` is `row + n`
(`WideWindow.scala:260-266`). A frame whose start sits after its end is empty
(`:254`). `first_value` and `last_value` are null when the frame is empty (`:16-17`).

A RANGE frame without a literal offset uses the peer group for `CurrentRow` and the
partition for an unbounded bound (`:283-294`). A RANGE literal offset is a value
distance on one numeric order key, peers included (`:11-15`, `:298-330`). Zero or
several order keys throw `RANGE of a literal offset needs one ORDER BY key` (`:307-310`).
A non-numeric key throws `RANGE of a literal offset needs a numeric ORDER BY key`
(`:386-388`). A null order key keeps that peer group and does not apply the distance
(`:313`). Int, long, double, float, and decimal keys supply the distance (`:379-385`).

Both paths call `WideWindow.rank`. The columnar plan uses it directly. The row plan
packs every input partition into one batch first (`WindowRows.scala:6-10`, `:34-40`).
The order above is therefore one order for the whole input, and the window does not
spill (`WideWindow.scala:18`).

## Nulls and output order

Rows are ordered by the partition keys ascending, then the window keys, then the input
index (`WideWindow.scala:8-9`, `:46-67`). That order is the output order. Equal keys
keep input order, because the sort falls through to the input index (`:66-67`). The
partition keys in that sort are ascending (`:54`).

A null in a partition key or an order key orders after every present value, in both
directions. The null test runs before `descending` flips the comparison, and two nulls
compare equal (`:758-784`). Nulls in one partition key therefore form one group, after
the present keys. A key kind other than int, long, double, string, or decimal throws
`window key N is KIND` (`:782-783`).

`IGNORE NULLS` on `lag`, `lead`, `first_value`, and `last_value` skips null source rows.
The default is respect nulls: each of those cases stores `ignoreNulls = false`
(`WindowFn.scala:13-14`, `:24-27`).

`lag` and `lead` stay inside the partition. Offset 0 reads the current row. A positive
offset steps backward for `lag` and forward for `lead`. A step that leaves the partition
is missing (`WideWindow.scala:444-456`). `IGNORE NULLS` counts only present source rows
(`:457-466`). A missing row writes the literal default, and no default stays null
(`:542-555`, `:624-627`). A default of the wrong kind throws `lag default VALUE is not a
KIND`. A float column rejects every present default with `lag default VALUE is not a
float` (`:639-642`).

## SQL windows

`SqlWindow` binds a window in the select list and calls `windowColumns`
(`SqlWindow.scala:13-28`, `:68-69`). The appended name is `defaultName_N`, where `N` is
the binder's next column index. Ranking, running aggregates, `lag` / `lead`,
`first_value` / `last_value`, `IGNORE NULLS`, named windows, explicit frames, and the
refusals are tabulated in [SQL-REFERENCE.md](SQL-REFERENCE.md). A frame on a ranking
function or on `lag` / `lead`, a RANGE offset that is not one numeric order key, and
`IGNORE NULLS` on any other function name the node (`SqlWindow.scala:23-27`).

## Example

The program below sits outside `com.ewoodbury.scarlet`. It builds wide rows and appends
`row_number` and a running `sum`, partitioned by department and ordered by amount. It
was compiled and run on Homebrew JDK 17 against the built modules of this commit. A
second run printed the same lines.

```scala
import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.{SortKey, WideInput, WindowCall, WindowFn}

object WindowOperationsExample:
  def main(args: Array[String]): Unit =
    val sales = DistCollection.ofColumns(
      Vector(
        WideInput.ints("dept", Array(1, 1, 2, 1)),
        WideInput.ints("amount", Array(10, 30, 5, 20)),
      ),
      1,
    )
    val ranked = sales.windowColumns(
      Vector(0),
      Vector(SortKey(1, false)),
      Vector(
        WindowCall(WindowFn.RowNumber, "rn"),
        WindowCall(WindowFn.Sum(1), "running"),
      ),
    )
    ranked.collect().foreach(row => println(row.cells.mkString(",")))
```

```
Int32(1),Int32(10),Int64(1),Int64(10)
Int32(1),Int32(20),Int64(2),Int64(30)
Int32(1),Int32(30),Int64(3),Int64(60)
Int32(2),Int32(5),Int64(1),Int64(5)
```
