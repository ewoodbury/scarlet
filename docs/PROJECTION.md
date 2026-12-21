# Projection and column selection reference

`DistCollection.projectColumns` — how `(ordinal, name)` pairs pick, reorder, rename, and drop
wide-row columns; what the plan refuses and with which exact messages; what stays unchanged
through a projection; how the node lowers; and how the SQL select list reaches it. Every claim
cites the code on `origin/main` (`aed93133`); this document adds no API. Citations without a
module prefix are relative to `modules/scarlet-api/src/main/scala/com/ewoodbury/scarlet/api/`;
`NarrowPipeline.scala` and `WideBatch.scala` are in
`modules/scarlet-columnar/src/main/scala/com/ewoodbury/scarlet/columnar/`; `Executor.scala`,
`WidePack.scala`, `PhysicalPlanner.scala`, `WideLowering.scala`, and `PhysicalOpShape.scala` are
in `modules/scarlet-execution/src/main/scala/com/ewoodbury/scarlet/execution/`;
`Optimize.scala`, `WideRel.scala`, `WideSchema.scala`, and `ScarletConf.scala` are in
`modules/scarlet-core/src/main/scala/com/ewoodbury/scarlet/core/`; `SqlFinish.scala` is in
`modules/scarlet-sql/src/main/scala/com/ewoodbury/scarlet/sql/`. The method table is
`docs/DISTCOLLECTION-API.md`; the column kinds are `docs/COLUMN-KINDS.md`; the SQL surface is
`docs/SQL-REFERENCE.md`.

## The method

```scala
def projectColumns(spec: Vector[(Int, String)])(using ev: A =:= WideRow): DistCollection[WideRow]
```

(`DistCollection.scala:56-63`.) It "Drops, reorders, or renames wide-row columns" and "does not
compute a new column" (`:52-54`). `spec` is output order: each pair is a source ordinal and the
output name (`:53-54`). So:

- **Drop**: omit an ordinal from `spec`.
- **Reorder**: the position of a pair in `spec` is its position in the output.
- **Rename**: the second element of the pair.
- **Repeat**: listing one ordinal twice is refused (below).

The call is lazy: it wraps the plan in one `Rel.Project` whose spec is `Expr.Col(ordinal)` pairs
(`DistCollection.scala:59-62`), through `WideRel.map`, which runs the `Optimize` rewrite under
the `optimize` flag (on by default) and otherwise keeps the plan exactly as produced
(`WideRel.scala:31-38`; `ScarletConf.scala:42-47`).

## Refusals

Every refusal below was probed on `origin/main` (`aed93133`) with a three-column source and two
partitions, on the default columnar path and with `columnarExecution = false`; both paths
produced the same `IllegalArgumentException` message in every case.

| Bad spec | Message (observed) | Checker sources |
| --- | --- | --- |
| Out-of-range ordinal, e.g. `(3, "b")` on width 3 | `column 3 outside width 3` | row path `WidePack.scala:69-72` (`fieldAt`), `:74-77` (`cellAt`); the columnar lowering legality check rejects the spec first (`Executor.scala:567-573`), so the row-path message is what surfaces; the columnar kernel's own message is `project column $ordinal outside width ${fields.size}` (`NarrowPipeline.scala:203-213`) |
| Empty spec | `requirement failed: project needs a column` | `WidePack.scala:50` (row); `WideBatch.scala:70` (columnar kernel) |
| Repeated ordinal, e.g. `(0, "a"), (0, "b")` | `requirement failed: project ordinals must be unique` | `WidePack.scala:55` (row); `WideBatch.scala:71` (columnar kernel) |
| Repeated output name the input does not repeat at those ordinals | `requirement failed: column names must be unique` | `WidePack.scala:53` (row); the columnar legality check allows a repeated name only when the input already repeats that name at the ordinal (`Executor.scala:571-573`) |
| Empty output name | `requirement failed: column name must not be empty` | `WidePack.scala:52` (row); `ColumnField`'s own require (`WideSchema.scala:25-26`); the columnar legality check requires a non-empty name (`Executor.scala:569-570`) |

The row-path checker is `WidePack.checked` (`WidePack.scala:49-55`); the columnar legality check
is `Executor.legal` (`Executor.scala:567-573`): non-empty, every name non-empty, every ordinal in
range, ordinals distinct, and a repeated name only where the input already repeats that name at
that ordinal. The kernel re-checks at run time: `WideBatch.project` requires a non-empty,
ordinal-distinct list (`WideBatch.scala:69-73`), and the fused step re-checks the ordinal range
while renaming (`NarrowPipeline.scala:199-200`, `:203-213`).

## Kinds and nulls

A projection changes names, not kinds, values, or nulls:

- The columnar step renames by copying the source `ColumnField` and replacing only its name
  (`NarrowPipeline.scala:203-213`), and gathers the source columns as they are
  (`WideBatch.scala:69-73`).
- The row path copies the source field and cell per pair (`WidePack.scala:63-67`).

Output kinds are therefore the source kinds, one per ordinal, in `spec` order — including
`Date`, `Timestamp`, `Decimal`, `Float32`, and `Bool` columns (`ColumnKind`,
`WideSchema.scala:21-23`; DATE and TIMESTAMP exist since 140, `2dd0c113`). Projection is
kind-agnostic: it gathers any column kind. A null cell stays null (`Cell.Null`,
`WideSchema.scala:247`).

## Execution, lowering, and SQL

- **Columnar.** `Rel.Project` with an all-`Expr.Col` spec lowers through `Executor.projectSteps`
  (`Executor.scala:497-501`) to `PhysicalOp.WideProject(child, steps, fields)`, whose stored
  `fields` are the output schema (`PhysicalPlanner.scala:143-145`, `:380-385`;
  `WideLowering.scala:19`). The
  kernel step is `Step.Project`: rename plus gather (`NarrowPipeline.scala:199-200`). In
  `explain`, the shape is `WideProject(...)` — or `WideCompute(...)` when a compute step fuses
  into the same node (`PhysicalOpShape.scala:39-43`).
- **Row.** An all-`Expr.Col` spec runs `WidePack.checked` plus `WidePack.keep` per partition
  (`PhysicalPlanner.scala:255-263`; `WidePack.scala:49-61`).
- **Optimize.** Under the flag, `WideRel.map` rewrites the tree (`WideRel.scala:34-37`): an
  identity project disappears, a project over a project collapses by substituting the inner spec,
  a project over a union all drops the same columns in both arms, a project can drop below a sort
  that keeps every sort key, and unread columns are pruned under the project
  (`Optimize.scala:36-66`, with the filter-below-project rule at `:67-70`).
- **SQL.** The finish stage runs "Order, then project, then limit" (`SqlFinish.scala:15-20`). An
  empty select spec leaves the rows untouched and an identity spec leaves them untouched too;
  anything else calls `rows.projectColumns(spec)` — the SQL select list and its aliases reach the
  same node the typed API builds (`SqlFinish.scala:190-202`). The join and distinct rules around
  it are `docs/SQL-REFERENCE.md`.

## Example

One complete example outside `com.ewoodbury.scarlet` that reorders, renames, and drops columns,
including a null cell. Compiled with the Scala 3.10.1 compiler (Homebrew JDK 17) against this
worktree's `scarlet-tests/Test/fullClasspath` and run there; the rows are sorted locally for a
stable display.

```scala
package com.example.projection

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.{Cell, WideInput}

object ProjectionExample:
  def main(args: Array[String]): Unit =
    val staff = DistCollection.ofColumns(
      Vector(
        WideInput.strings("name", Array("ada", "bo", "cy")),
        WideInput.nullableStrings("dept", Array("eng", "", "ops"), Array(true, false, true)),
        WideInput.longs("salary", Array(100L, 200L, 300L)),
        WideInput.bools("active", Array(true, true, false)),
      ),
      2,
    )
    // spec is output order: (source ordinal, output name). salary moves first and is renamed
    // pay; dept is renamed team; active is dropped by omission.
    val projected = staff.projectColumns(Vector((2, "pay"), (0, "who"), (1, "team")))
    val rows = projected.collect().toSeq.sortBy { row =>
      row.cells.head match
        case Cell.Int64(v) => v
        case _             => 0L
    }
    rows.foreach { row =>
      val cells = row.fields.map(_.name).zip(row.cells.map(value)).map { case (name, v) =>
        s"$name=$v"
      }
      println(cells.mkString(", "))
    }

  def value(cell: Cell): String = cell match
    case Cell.Null    => "null"
    case Cell.Utf8(v) => v
    case Cell.Int64(v) => v.toString
    case other        => other.toString
```

Actual output:

```text
pay=100, who=ada, team=eng
pay=200, who=bo, team=null
pay=300, who=cy, team=ops
```

What the output shows: `salary` moved to the first position and renamed `pay`; `name` renamed
`who`; `dept` renamed `team`; `active` dropped by omission; the null `dept` cell stayed null; the
output fields are exactly `(pay, who, team)` in `spec` order.
