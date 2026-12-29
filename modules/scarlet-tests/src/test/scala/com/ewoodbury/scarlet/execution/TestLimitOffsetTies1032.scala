package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}

/**
 * `ORDER BY ... LIMIT ... OFFSET ...` with fully determined orders (tie-breaking keys), after
 * joins, after `GROUP BY`, inside derived tables and CTEs, with `OFFSET` past the end and
 * `LIMIT 0`, verified with [[SqlQueryCheck.agreePaths]] against DuckDB.
 */
final class TestLimitOffsetTies1032 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def input(name: String, kind: ColumnKind, cells: Vector[Cell]): WideInput =
    WideInput.ofCells(ColumnField(name, kind), cells)

  private val r: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      input("id", ColumnKind.Int32, Vector(1, 2, 3, 4, 5, 6).map(Cell.Int32.apply)),
      input("v", ColumnKind.Int32, Vector(30, 10, 20, 10, 30, 20).map(Cell.Int32.apply)),
      input(
        "n",
        ColumnKind.Int32,
        Vector(Cell.Int32(2), Cell.Null, Cell.Int32(1), Cell.Null, Cell.Int32(3), Cell.Null),
      ),
    ),
    2,
  )

  private val q: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      input("id", ColumnKind.Int32, Vector(1, 2, 3, 4).map(Cell.Int32.apply)),
      input("w", ColumnKind.Int64, Vector(500L, 400L, 600L, 300L).map(Cell.Int64.apply)),
    ),
    1,
  )

  private val empty: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array.empty[Int]),
      WideInput.ints("v", Array.empty[Int]),
    ),
    1,
  )

  private val tables: Map[String, Dataset[Row]] = Map("r" -> r, "q" -> q, "empty" -> empty)

  "LIMIT with a tie-breaking key" should "agree with DuckDB" in {
    agreePaths(
      "select id, v from r order by v, id limit 3",
      List(
        Vector(Cell.Int32(2), Cell.Int32(10)),
        Vector(Cell.Int32(4), Cell.Int32(10)),
        Vector(Cell.Int32(3), Cell.Int32(20)),
      ),
      tables,
    )
  }

  "LIMIT with a descending tie-break" should "agree with DuckDB" in {
    agreePaths(
      "select id, v from r order by v, id desc limit 2",
      List(
        Vector(Cell.Int32(4), Cell.Int32(10)),
        Vector(Cell.Int32(2), Cell.Int32(10)),
      ),
      tables,
    )
  }

  "OFFSET past the end" should "give no rows" in {
    agreePaths(
      "select id, v from r order by v, id limit 2 offset 10",
      List.empty[Vector[Cell]],
      tables,
    )
  }

  "LIMIT 0" should "give no rows" in {
    agreePaths(
      "select id, v from r order by v, id limit 0",
      List.empty[Vector[Cell]],
      tables,
    )
  }

  "an explicit zero OFFSET" should "agree with DuckDB" in {
    agreePaths(
      "select id, v from r order by v desc, id limit 2 offset 0",
      List(
        Vector(Cell.Int32(1), Cell.Int32(30)),
        Vector(Cell.Int32(5), Cell.Int32(30)),
      ),
      tables,
    )
  }

  "LIMIT and OFFSET after an inner join" should "agree with DuckDB" in {
    agreePaths(
      "select r.id, q.w from r join q on q.id = r.id order by q.w desc, r.id limit 3 offset 1",
      List(
        Vector(Cell.Int32(1), Cell.Int64(500L)),
        Vector(Cell.Int32(2), Cell.Int64(400L)),
        Vector(Cell.Int32(4), Cell.Int64(300L)),
      ),
      tables,
    )
  }

  "LIMIT and OFFSET after a left join" should "agree with DuckDB" in {
    agreePaths(
      "select r.id, q.w from r left join q on q.id = r.id order by r.id limit 4 offset 2",
      List(
        Vector(Cell.Int32(3), Cell.Int64(600L)),
        Vector(Cell.Int32(4), Cell.Int64(300L)),
        Vector(Cell.Int32(5), Cell.Null),
        Vector(Cell.Int32(6), Cell.Null),
      ),
      tables,
    )
  }

  "LIMIT and OFFSET after GROUP BY" should "agree with DuckDB" in {
    agreePaths(
      "select v, count(*) as c from r group by v order by v limit 2 offset 1",
      List(
        Vector(Cell.Int32(20), Cell.Int64(2L)),
        Vector(Cell.Int32(30), Cell.Int64(2L)),
      ),
      tables,
    )
  }

  "OFFSET past the end after GROUP BY" should "give no rows" in {
    agreePaths(
      "select v, count(*) as c from r group by v order by v limit 1 offset 5",
      List.empty[Vector[Cell]],
      tables,
    )
  }

  "LIMIT inside a derived table" should "agree with DuckDB" in {
    agreePaths(
      "select id from (select id, v from r order by v, id limit 4) d order by id",
      List(
        Vector(Cell.Int32(2)),
        Vector(Cell.Int32(3)),
        Vector(Cell.Int32(4)),
        Vector(Cell.Int32(6)),
      ),
      tables,
    )
  }

  "LIMIT inside a CTE" should "agree with DuckDB" in {
    agreePaths(
      "with top as (select id, v from r order by v desc, id limit 3) select id, v from top order by id",
      List(
        Vector(Cell.Int32(1), Cell.Int32(30)),
        Vector(Cell.Int32(3), Cell.Int32(20)),
        Vector(Cell.Int32(5), Cell.Int32(30)),
      ),
      tables,
    )
  }

  "NULLS LAST with a tie-break" should "agree with DuckDB" in {
    agreePaths(
      "select id, n from r order by n nulls last, id limit 3",
      List(
        Vector(Cell.Int32(3), Cell.Int32(1)),
        Vector(Cell.Int32(1), Cell.Int32(2)),
        Vector(Cell.Int32(5), Cell.Int32(3)),
      ),
      tables,
    )
  }

  "NULLS FIRST with a tie-break" should "stay refused by name" in {
    // DuckDB returns (2, null), (4, null); SqlOrder refuses NULLS FIRST tails.
    refused(
      "select id, n from r order by n nulls first, id limit 2",
      "ORDER BY is not supported",
      tables,
    )
  }

  "LIMIT on an empty input" should "give no rows" in {
    agreePaths(
      "select id, v from empty order by id limit 3",
      List.empty[Vector[Cell]],
      tables,
    )
  }

end TestLimitOffsetTies1032
