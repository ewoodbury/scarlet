# Wide-row joins reference

The wide-row joins of `DistCollection[WideRow]`: the six forms, how the auto strategy picks
broadcast or hash, which keys and null keys are accepted, the output schema, order, partitions,
and spill, and one compiled and run example. Every claim cites the code on `origin/main`
(`d1c9a47b`); this document adds no API. Citations without a module prefix are relative to
`modules/scarlet-api/src/main/scala/com/ewoodbury/scarlet/api/`; `WideJoin.scala` and
`WideExchange.scala` are in
`modules/scarlet-columnar/src/main/scala/com/ewoodbury/scarlet/columnar/`; `ColumnJoin.scala`,
`ColumnLower.scala`, `JoinCost.scala`, `WideJoinKind.scala`, `WideLowering.scala`,
`PhysicalPlanner.scala`, `PlanInfo.scala`, `PhysicalOpShape.scala`, and `RunJoin.scala` are in
`modules/scarlet-execution/src/main/scala/com/ewoodbury/scarlet/execution/`; `ScarletConf.scala`,
`WideSchema.scala`, and `WideColumns.scala` are in
`modules/scarlet-core/src/main/scala/com/ewoodbury/scarlet/core/`. The method table is
`docs/DISTCOLLECTION-API.md`; the typed pair joins are `docs/KEYED-OPERATIONS.md`; the null-key
and spill canon is `docs/SPILL-AND-NULLS.md`; join measurements are `docs/JOIN-PARALLELISM.md`;
the SQL `FROM`/join surface is `docs/SQL-REFERENCE.md`.

## The six forms

All six are lazy transformations on a `DistCollection[WideRow]` requiring `A =:= WideRow`; the
right side is the build. Each builds one `Rel.Join` through the shared `wideJoin` helper
(`DistCollectionJoins.scala:59-72`), and none triggers computation (`DistCollection.scala:5-7`).

| Method | Strategy | Source |
| --- | --- | --- |
| `joinColumns(right, leftKey, rightKey)` | auto: broadcast or hash (inner) | `DistCollectionJoins.scala:11-18` |
| `hashJoinColumns(right, leftKey, rightKey)` | inner, pinned to hash | `:20-24` |
| `broadcastJoinColumns(right, leftKey, rightKey)` | inner, pinned to broadcast | `:26-33` |
| `leftJoinColumns(right, leftKey, rightKey)` | auto: broadcast or hash (left outer) | `:35-42` |
| `hashLeftJoinColumns(right, leftKey, rightKey)` | left outer, pinned to hash | `:44-48` |
| `broadcastLeftJoinColumns(right, leftKey, rightKey)` | left outer, pinned to broadcast | `:50-57` |

The two auto forms state the rule themselves: a known build count at or under the broadcast
threshold broadcasts, anything else hashes (`:12-13`, `:36-38`). The pinned broadcast forms name
the same multiset as their hash counterparts (`:26-33`, `:50-57`).

## Strategy selection

- **Threshold.** `ScarletConf.broadcastJoinThreshold`, a record count, default `1000`, validated
  `>= 0` (`ScarletConf.scala:18-19`, `:156-157`).
- **Columnar pick.** `JoinCost.preferBroadcast(build)` is true when the build side is a scan, or a
  `WideFilter`/`WideProject` wrapper over one, whose every partition stores its size and whose
  total is at or under the threshold. A negative size is unknown, and an unknown count stays a
  hash join. No sampling, no predicate estimation (`JoinCost.scala:3-13`, `:16-37`).
- **Hints.** `hashJoinColumns` and `hashLeftJoinColumns` pin `Some(false)`, the broadcast forms
  pin `Some(true)`, and the hint wins over the count check (`DistCollectionJoins.scala:20-33`,
  `:44-57`; `ColumnLower.scala:71-85`).
- **Side swap.** An unhinted inner join whose two sides both have a known row count, with the
  left strictly smaller and both keys of the same kind (`Schema.sameKind`, decimal scale
  included), puts the smaller side on the right as the build, then a `WideProject` restores the
  original output order and names; the surviving key stands in for the dropped left key
  (`ColumnLower.scala:5-14`, `:29-69`, `:87-94`, `:96-113`). A left join is never reordered
  (`:10-11`).
- **Build byte budget.** `ScarletConf.broadcastBuildBudgetBytes` (default 64 MiB,
  `ScarletConf.scala:21-26`) is enforced on the typed pair broadcast path, which throws
  `IllegalStateException` over the budget (`RunJoin.scala:141`, `:203`, `:305`, `:661`, `:690`,
  `:774`, `:791`). The wide-column path does not read it: `WideJoin.broadcast` takes no conf and
  `ColumnJoin.broadcastJoin` gathers whatever the build holds (`WideJoin.scala:57-64`;
  `ColumnJoin.scala:68-98`).

## Keys

- **Accepted kinds.** int with int, long with long, decimal with decimal, date with date, and
  timestamp with timestamp. A Date key hashes as its day count and a Timestamp key as its
  microseconds, with the same bucket rules as int and long keys; Date does not join Int32, and Timestamp
  does not join Int64. The kernel checks at
  run time: a mismatch or unsupported kind throws
  `IllegalArgumentException("wide join key must be int, long, decimal, date, or timestamp, found $kind and $other")`
  (`WideJoin.scala:416-438`), and a single unsupported kind at match time throws the same message
  with one kind (`:190-193`). The planner-level check accepts int/int, long/long, decimal/decimal
  including mixed scales, date with date, and timestamp with timestamp (`WideLowering.scala:80-92`,
  `:108-117`). The API scaladoc says "one int
  or long column" (`DistCollectionJoins.scala:12`, `:36`); the kernel also accepts decimal keys
  (`WideJoin.scala:6`, `:188-189`, `:432`).
- **Ordinals.** Each key ordinal must be inside its side's schema, else
  `"left key N is outside the row"` / `"right key N is outside the row"`
  (`WideJoin.scala:422-426`).
- **Other kinds.** String, float, and bool columns are not join keys
  (`WideLowering.scala:108-117`); they are fine as payload columns, and the left-outer
  absence fill covers every column kind including Date and Timestamp (`WideJoin.scala:350-370`).

## Null keys and payloads

- A null key is not inserted and not probed: it is dropped on both sides and never matches, for
  every strategy (`WideJoin.scala:8-10`; the hash split skips null keys, `:277-281`; the
  scaladocs state it, `DistCollectionJoins.scala:13`, `:37`).
- On a left outer join a null left key drops the row entirely: the preserve pass keeps only
  present-key rows with no build hit (`WideJoin.scala:334-339`).
- A null payload stays: payload columns are copied by row index, null and all
  (`WideJoin.scala:8-10`, `:222-226`).

## Output schema

- **Column order.** Every left column, then every right column except the right key
  (`outputFields`, `WideJoin.scala:134-140`, `:17`). The right key column is dropped; the left
  key survives at its ordinal. After the planner's side swap, the restoring `WideProject` puts
  the columns back in the original order with the original names (`ColumnLower.scala:48-67`,
  `:96-113`).
- **Names.** The schema is a positional `Vector[ColumnField]` (`WideSchema.scala:280`); a right
  payload column that shares a name with a left column keeps both — names may repeat.
- **Multiplicity.** One output row per match pair: a left row with three build matches emits
  three rows (`matchRows`, `WideJoin.scala:194-227`). A join whose concatenated result would
  exceed `Int.MaxValue` rows fails (`:389`).
- **Unmatched left rows (left outer).** Each present-key left row with no build hit is kept once;
  its right non-key columns are invalid — null (`preserve`, `WideJoin.scala:322-348`; the
  per-kind absence fill, `:350-370`). As the scaladoc puts it, "A missing partner is invalid. A
  stored zero stays present." (`:18`, `:79-81`): a matched row's zero value keeps its validity,
  and only the absence fill writes nulls.

## Order, partitions, and spill

- **Hash.** Both sides are split into `max(defaultShufflePartitions, 1)` buckets
  (`ColumnJoin.scala:40`; `ScarletConf.scala:11`) by `floorMod(hash, width)` — the int value
  itself, `Long.hashCode` for long, `DecimalRules.hash` for decimal, the day count for date, and
  `Long.hashCode` of the microseconds for timestamp (`WideJoin.scala:302-317`).
  Each bucket joins with itself and emits one output batch per bucket, including an empty bucket
  (an empty batch still carries the output schema, `:377-399`); results stay in bucket order
  (`:12-13`, `:23-26`, `:41-54`). There is no global order guarantee; within a bucket rows keep
  input order (`split`, `:263-300`).
- **Broadcast.** The right side is hashed once, every left batch probes it, and the result is one
  batch gathered to one partition (`WideJoin.scala:16`, `:57-76`; `ColumnJoin.scala:9-11`,
  `:68-98`).
- Neither path writes through the job-scoped shuffle: on a single node the batches are already
  local (`ColumnJoin.scala:7-12`).
- **Spill.** Hash buckets pass through `WideExchange.hold` (`WideExchange.scala:75-81`).
  `spillEnabled` is false by default (`ScarletConf.scala:73`), so nothing is written. With it on,
  a bucket whose retained-byte estimate — `retainedBytes` (`WideExchange.scala:35-38`) — is over
  `spillBudgetBytes` (default 64 MiB, `ScarletConf.scala:106`), or whose rows exceed `Int.MaxValue`,
  is written to the spill store and read back (`WideExchange.scala:94-102`). Every column kind —
  int, long, float, float32, bool, dictionary strings, decimal, date, and timestamp — is written
  with its validity words, then its values (`WideExchange.scala:11-16`). Broadcast reads neither
  flag. The estimator and refusal rules are `docs/SPILL-AND-NULLS.md`.
- The whole wide path is columnar: `PhysicalPlanner.lower` returns `None` when
  `columnarExecution` is false (`PhysicalPlanner.scala:796-802`).

## explain

The join's physical shape is the strategy tag — `WideHashJoin`, `WideBroadcastJoin`,
`WideHashLeftJoin`, or `WideBroadcastLeftJoin` (`WideJoinKind.scala:18-23`) — rendered as
`TAG(left.shape,right.shape)` (`PhysicalOpShape.scala:44-46`). The distribution info puts a
broadcast on one partition and a hash on the left key (`PlanInfo.scala:58-61`).

## Example

One complete example outside `com.ewoodbury.scarlet` that runs an inner `joinColumns` and a
`leftJoinColumns` with an unmatched left row and a null key. Compiled with the Scala 3.10.1
compiler (Homebrew JDK 17) against this worktree's `scarlet-tests/Test/fullClasspath` and run
there; the rows are sorted locally for a stable display, because join output order is
unspecified.

```scala
package com.example.widejoins

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.{Cell, WideInput, WideRow}

object WideJoinsExample:
  def main(args: Array[String]): Unit =
    // Employees: an int id (one null key), a name.
    val employees = DistCollection.ofColumns(
      Vector(
        WideInput.nullableInts("id", Array(1, 2, 0, 3), Array(true, true, false, true)),
        WideInput.strings("name", Array("ada", "bo", "cy", "di")),
      ),
      2,
    )
    // Seats: an int id and a department. Key 1 matches twice; 3 is absent.
    val seats = DistCollection.ofColumns(
      Vector(
        WideInput.ints("id", Array(1, 2, 1)),
        WideInput.strings("dept", Array("eng", "ops", "sales")),
      ),
      1,
    )

    def value(cell: Cell): String = cell match
      case Cell.Int32(v) => v.toString
      case Cell.Utf8(v)  => v
      case Cell.Null     => "null"
      case other         => other.toString

    def show(label: String, rows: Iterable[WideRow]): Unit =
      println(label)
      rows.toSeq
        .sortBy(row => row.cells.map(value).mkString("|"))
        .foreach { row =>
          val cells = row.fields.map(_.name).zip(row.cells.map(value)).map {
            case (name, v) => s"$name=$v"
          }
          println("  " + cells.mkString(", "))
        }

    val inner = employees.joinColumns(seats, 0, 0)
    val outer = employees.leftJoinColumns(seats, 0, 0)

    // With a three-row build, both auto-select broadcast; the shape names it.
    println("inner physical: " + inner.explain().linesIterator.find(_.startsWith("Wide")).getOrElse("?"))
    println("outer physical: " + outer.explain().linesIterator.find(_.startsWith("Wide")).getOrElse("?"))
    show("inner joinColumns:", inner.collect())
    show("leftJoinColumns:", outer.collect())
```

Actual output:

```text
inner physical: WideBroadcastJoin(Scan,Scan)
outer physical: WideBroadcastLeftJoin(Scan,Scan)
inner joinColumns:
  id=1, name=ada, dept=eng
  id=1, name=ada, dept=sales
  id=2, name=bo, dept=ops
leftJoinColumns:
  id=1, name=ada, dept=eng
  id=1, name=ada, dept=sales
  id=2, name=bo, dept=ops
  id=3, name=di, dept=null
```

What the output shows: the right key column (`seats.id`) is dropped and the left key survives;
key 1 emits the cartesian product (eng and sales); the null-key employee (`cy`) is dropped by
both forms; the unmatched employee (`di`) is absent from the inner join and kept once with
`dept=null` by the left outer join; the three-row build is at or under the default threshold of
1000, so both auto forms picked broadcast, as the physical shapes name.
