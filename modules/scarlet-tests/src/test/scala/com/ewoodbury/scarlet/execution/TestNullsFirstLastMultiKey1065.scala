package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}

/**
 * Multi-key `ORDER BY` mixing `ASC`/`DESC` with `NULLS LAST` on every key, after `GROUP BY`,
 * joins, and in window `ORDER BY`. `NULLS LAST` asks for the order Scarlet already produces, so it
 * matches DuckDB through all paths. `NULLS FIRST` asks for a different order and stays refused by
 * name in `SqlFinish`/`SqlWindow` (via `SqlOrder.refuseTail`).
 */
final class TestNullsFirstLastMultiKey1065 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def input(name: String, kind: ColumnKind, cells: Vector[Cell]): WideInput =
    WideInput.ofCells(ColumnField(name, kind), cells)

  private def i32(value: Int): Cell = Cell.Int32(value)
  private def i64(value: Long): Cell = Cell.Int64(value)

  private val m: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      input(
        "a",
        ColumnKind.Int32,
        Vector(
          i32(2),
          Cell.Null,
          i32(1),
          i32(2),
          Cell.Null,
          i32(1),
          i32(3),
          i32(2),
          Cell.Null,
          i32(3),
          i32(1),
          Cell.Null,
        ),
      ),
      input(
        "b",
        ColumnKind.Int32,
        Vector(
          i32(1),
          i32(3),
          i32(2),
          Cell.Null,
          i32(1),
          Cell.Null,
          i32(2),
          i32(3),
          Cell.Null,
          i32(1),
          i32(3),
          i32(2),
        ),
      ),
      input(
        "v",
        ColumnKind.Int32,
        Vector(
          i32(10),
          i32(20),
          i32(30),
          i32(40),
          i32(50),
          i32(60),
          i32(70),
          i32(80),
          i32(90),
          i32(100),
          i32(110),
          i32(120),
        ),
      ),
    ),
    3,
  )

  private val r: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      input("k", ColumnKind.Int32, Vector(i32(1), i32(2), Cell.Null, i32(3))),
      input("w", ColumnKind.Int64, Vector(i64(100), i64(200), i64(300), i64(400))),
    ),
    2,
  )

  private val empty: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("a", Array.empty[Int]),
      WideInput.ints("b", Array.empty[Int]),
      WideInput.ints("v", Array.empty[Int]),
    ),
    3,
  )

  private val tables: Map[String, Dataset[Row]] = Map("m" -> m, "r" -> r, "empty" -> empty)

  "two keys, ascending then descending" should "keep nulls last on both" in {
    agreePaths(
      "select a, b, v from m order by a asc nulls last, b desc nulls last, v",
      List(
        Vector(i32(1), i32(3), i32(110)),
        Vector(i32(1), i32(2), i32(30)),
        Vector(i32(1), Cell.Null, i32(60)),
        Vector(i32(2), i32(3), i32(80)),
        Vector(i32(2), i32(1), i32(10)),
        Vector(i32(2), Cell.Null, i32(40)),
        Vector(i32(3), i32(2), i32(70)),
        Vector(i32(3), i32(1), i32(100)),
        Vector(Cell.Null, i32(3), i32(20)),
        Vector(Cell.Null, i32(2), i32(120)),
        Vector(Cell.Null, i32(1), i32(50)),
        Vector(Cell.Null, Cell.Null, i32(90)),
      ),
      tables,
    )
  }

  "two keys, descending then ascending" should "keep nulls last on both" in {
    agreePaths(
      "select a, b, v from m order by a desc nulls last, b asc nulls last, v",
      List(
        Vector(i32(3), i32(1), i32(100)),
        Vector(i32(3), i32(2), i32(70)),
        Vector(i32(2), i32(1), i32(10)),
        Vector(i32(2), i32(3), i32(80)),
        Vector(i32(2), Cell.Null, i32(40)),
        Vector(i32(1), i32(2), i32(30)),
        Vector(i32(1), i32(3), i32(110)),
        Vector(i32(1), Cell.Null, i32(60)),
        Vector(Cell.Null, i32(1), i32(50)),
        Vector(Cell.Null, i32(2), i32(120)),
        Vector(Cell.Null, i32(3), i32(20)),
        Vector(Cell.Null, Cell.Null, i32(90)),
      ),
      tables,
    )
  }

  "three keys, descending value tiebreak" should "keep nulls last on every key" in {
    agreePaths(
      "select a, b, v from m order by a desc nulls last, v desc nulls last",
      List(
        Vector(i32(3), i32(1), i32(100)),
        Vector(i32(3), i32(2), i32(70)),
        Vector(i32(2), i32(3), i32(80)),
        Vector(i32(2), Cell.Null, i32(40)),
        Vector(i32(2), i32(1), i32(10)),
        Vector(i32(1), i32(3), i32(110)),
        Vector(i32(1), Cell.Null, i32(60)),
        Vector(i32(1), i32(2), i32(30)),
        Vector(Cell.Null, i32(2), i32(120)),
        Vector(Cell.Null, Cell.Null, i32(90)),
        Vector(Cell.Null, i32(1), i32(50)),
        Vector(Cell.Null, i32(3), i32(20)),
      ),
      tables,
    )
  }

  "a grouped count" should "order the group key nulls last" in {
    agreePaths(
      "select a, count(*) as c from m group by a order by a asc nulls last, c desc nulls last",
      List(
        Vector(i32(1), i64(3)),
        Vector(i32(2), i64(3)),
        Vector(i32(3), i64(2)),
        Vector(Cell.Null, i64(4)),
      ),
      tables,
    )
  }

  "two grouped keys" should "order both nulls last" in {
    agreePaths(
      "select a, b, count(*) as c from m group by a, b " +
        "order by a desc nulls last, b asc nulls last, c desc nulls last",
      List(
        Vector(i32(3), i32(1), i64(1)),
        Vector(i32(3), i32(2), i64(1)),
        Vector(i32(2), i32(1), i64(1)),
        Vector(i32(2), i32(3), i64(1)),
        Vector(i32(2), Cell.Null, i64(1)),
        Vector(i32(1), i32(2), i64(1)),
        Vector(i32(1), i32(3), i64(1)),
        Vector(i32(1), Cell.Null, i64(1)),
        Vector(Cell.Null, i32(1), i64(1)),
        Vector(Cell.Null, i32(2), i64(1)),
        Vector(Cell.Null, i32(3), i64(1)),
        Vector(Cell.Null, Cell.Null, i64(1)),
      ),
      tables,
    )
  }

  "a join" should "order both sides nulls last, null keys never match" in {
    agreePaths(
      "select m.v, r.w from m join r on m.a = r.k " +
        "order by 1 asc nulls last, 2 desc nulls last",
      List(
        Vector(i32(10), i64(200)),
        Vector(i32(30), i64(100)),
        Vector(i32(40), i64(200)),
        Vector(i32(60), i64(100)),
        Vector(i32(70), i64(400)),
        Vector(i32(80), i64(200)),
        Vector(i32(100), i64(400)),
        Vector(i32(110), i64(100)),
      ),
      tables,
    )
  }

  "row_number in a window" should "number by nulls-last order" in {
    agreePaths(
      "select a, b, v, row_number() over (partition by a order by b asc nulls last, v) as rn " +
        "from m order by a asc nulls last, b asc nulls last, v",
      List(
        Vector(i32(1), i32(2), i32(30), i64(1)),
        Vector(i32(1), i32(3), i32(110), i64(2)),
        Vector(i32(1), Cell.Null, i32(60), i64(3)),
        Vector(i32(2), i32(1), i32(10), i64(1)),
        Vector(i32(2), i32(3), i32(80), i64(2)),
        Vector(i32(2), Cell.Null, i32(40), i64(3)),
        Vector(i32(3), i32(1), i32(100), i64(1)),
        Vector(i32(3), i32(2), i32(70), i64(2)),
        Vector(Cell.Null, i32(1), i32(50), i64(1)),
        Vector(Cell.Null, i32(2), i32(120), i64(2)),
        Vector(Cell.Null, i32(3), i32(20), i64(3)),
        Vector(Cell.Null, Cell.Null, i32(90), i64(4)),
      ),
      tables,
    )
  }

  "a running sum in a window" should "accumulate in nulls-last order" in {
    agreePaths(
      "select a, b, v, sum(v) over (partition by a order by b asc nulls last, v " +
        "rows unbounded preceding) as s from m order by a asc nulls last, b asc nulls last, v",
      List(
        Vector(i32(1), i32(2), i32(30), i64(30)),
        Vector(i32(1), i32(3), i32(110), i64(140)),
        Vector(i32(1), Cell.Null, i32(60), i64(200)),
        Vector(i32(2), i32(1), i32(10), i64(10)),
        Vector(i32(2), i32(3), i32(80), i64(90)),
        Vector(i32(2), Cell.Null, i32(40), i64(130)),
        Vector(i32(3), i32(1), i32(100), i64(100)),
        Vector(i32(3), i32(2), i32(70), i64(170)),
        Vector(Cell.Null, i32(1), i32(50), i64(50)),
        Vector(Cell.Null, i32(2), i32(120), i64(170)),
        Vector(Cell.Null, i32(3), i32(20), i64(190)),
        Vector(Cell.Null, Cell.Null, i32(90), i64(280)),
      ),
      tables,
    )
  }

  "empty input" should "give no rows with nulls last" in {
    agreePaths(
      "select a, b, v from empty order by a asc nulls last, b desc nulls last",
      List.empty[Vector[Cell]],
      tables,
    )
  }

  "NULLS FIRST on the first key" should "stay refused, in SqlFinish" in {
    refused("select a, b, v from m order by a asc nulls first, b, v", "is not supported", tables)
  }

  "NULLS FIRST on the second key" should "stay refused, in SqlFinish" in {
    refused(
      "select a, b, v from m order by a asc, b desc nulls first, v",
      "is not supported",
      tables,
    )
  }

  "NULLS FIRST after a GROUP BY" should "stay refused, in SqlFinish" in {
    refused(
      "select a, count(*) as c from m group by a order by a asc nulls first",
      "is not supported",
      tables,
    )
  }

  "NULLS FIRST on a join" should "stay refused, in SqlFinish" in {
    refused(
      "select m.a, r.k, m.v from m join r on m.a = r.k order by m.a desc nulls first, m.v",
      "is not supported",
      tables,
    )
  }

  "NULLS FIRST in a window ORDER BY" should "stay refused, in SqlWindow" in {
    refused(
      "select a, b, v, row_number() over (partition by a order by b asc nulls first, v) as rn " +
        "from m",
      "is not supported",
      tables,
    )
  }

  "NULLS FIRST on the last of three keys" should "stay refused, in SqlFinish" in {
    refused(
      "select a, b, v from m order by a asc nulls last, b asc nulls last, v desc nulls first",
      "is not supported",
      tables,
    )
  }
