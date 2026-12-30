package com.ewoodbury.scarlet.execution

import java.time.LocalDate

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * `BETWEEN` with computed, column, date, and mixed int/long bounds, verified with
 * [[SqlQueryCheck.agreePaths]] (optimize on/off, row path, DuckDB oracle). Bounds are computed
 * from other columns, reversed, null, and used in filters, `JOIN ON`, `CASE`, and `HAVING`.
 */
final class TestBetweenComputedBounds1005 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def day(text: String): Int = LocalDate.parse(text).toEpochDay.toInt

  private def input(name: String, kind: ColumnKind, cells: Vector[Cell]): WideInput =
    WideInput.ofCells(ColumnField(name, kind), cells)

  private val a: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      input("id", ColumnKind.Int32, Vector(1, 2, 3, 4, 5, 6, 7).map(Cell.Int32.apply)),
      input(
        "x",
        ColumnKind.Int32,
        Vector(
          Cell.Int32(10),
          Cell.Int32(3),
          Cell.Null,
          Cell.Int32(8),
          Cell.Int32(12),
          Cell.Int32(-2),
          Cell.Int32(0),
        ),
      ),
      input(
        "y",
        ColumnKind.Int32,
        Vector(
          Cell.Int32(5),
          Cell.Int32(5),
          Cell.Int32(5),
          Cell.Null,
          Cell.Int32(4),
          Cell.Int32(-1),
          Cell.Int32(0),
        ),
      ),
      input(
        "big",
        ColumnKind.Int64,
        Vector(
          Cell.Int64(1000L),
          Cell.Int64(2000L),
          Cell.Int64(3000L),
          Cell.Int64(4000L),
          Cell.Null,
          Cell.Int64(-5L),
          Cell.Int64(0L),
        ),
      ),
      input(
        "d",
        ColumnKind.Date,
        Vector(
          Cell.Date(day("2024-01-10")),
          Cell.Date(day("2024-02-01")),
          Cell.Null,
          Cell.Date(day("2023-12-31")),
          Cell.Date(day("2024-01-15")),
          Cell.Date(day("2024-01-10")),
          Cell.Null,
        ),
      ),
    ),
    2,
  )

  private val b: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      input("bid", ColumnKind.Int32, Vector(1, 2, 3, 4).map(Cell.Int32.apply)),
      input("yr", ColumnKind.Int32, Vector(1999, 2000, 1998, 2001).map(Cell.Int32.apply)),
      input("lo", ColumnKind.Int32, Vector(2, 4, -1, 6).map(Cell.Int32.apply)),
      input("hi", ColumnKind.Int32, Vector(8, 12, 2, 9).map(Cell.Int32.apply)),
      input(
        "bigb",
        ColumnKind.Int64,
        Vector(Cell.Int64(10L), Cell.Int64(20L), Cell.Int64(30L), Cell.Int64(40L)),
      ),
    ),
    2,
  )

  private val empty: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array.empty[Int]),
      WideInput.nullableInts("x", Array.empty[Int], Array.empty[Boolean]),
      WideInput.nullableInts("y", Array.empty[Int], Array.empty[Boolean]),
      WideInput.nullableLongs("big", Array.empty[Long], Array.empty[Boolean]),
      WideInput.nullableDates("d", Array.empty[Int], Array.empty[Boolean]),
    ),
    1,
  )

  private val tables: Map[String, Dataset[Row]] = Map("a" -> a, "b" -> b, "empty" -> empty)

  private def ids(rows: Int*): List[Vector[Cell]] = rows.map(id => Vector(Cell.Int32(id))).toList

  "a computed upper bound on a joined table" should "match DuckDB" in {
    /* Assignment 1218 folds constant arithmetic bounds, so the pushed join filter is a literal
     * one. */
    val _ = duckPaths(
      "select a.id from a join b on a.id = b.bid where b.yr between 1999 and 1999 + 2 order by a.id",
      tables,
    )
  }

  "computed bounds from another column" should "agree with DuckDB" in {
    agreePaths(
      "select id from a where x between y - 1 and y * 2 order by id",
      ids(1, 6, 7),
      tables,
    )
  }

  "NOT BETWEEN with computed bounds" should "agree with DuckDB" in {
    agreePaths(
      "select id from a where x not between y - 1 and y * 2 order by id",
      ids(2, 5),
      tables,
    )
  }

  "bounds in reverse order" should "match no rows" in {
    agreePaths("select id from a where x between 10 and 2 order by id", List.empty, tables)
  }

  "literal int bounds are inclusive" should "agree with DuckDB" in {
    agreePaths("select id from a where x between 0 and 10 order by id", ids(1, 2, 4, 7), tables)
  }

  "a DATE column with literal date bounds" should "agree with DuckDB" in {
    agreePaths(
      "select id from a where d between '2024-01-01' and '2024-01-31' order by id",
      ids(1, 5, 6),
      tables,
    )
  }

  "a NULL bound on either side" should "match no rows" in {
    agreePaths("select id from a where x between null and 10 order by id", List.empty, tables)
    agreePaths("select id from a where x between 2 and null order by id", List.empty, tables)
    agreePaths(
      "select id from a where d between '2024-01-01' and null order by id",
      List.empty,
      tables,
    )
  }

  "BETWEEN in JOIN ON" should "agree with DuckDB" in {
    agreePaths(
      "select a.id, b.yr from a join b on a.id = b.bid and b.yr between 1999 and 2001 order by a.id",
      List(
        Vector(Cell.Int32(1), Cell.Int32(1999)),
        Vector(Cell.Int32(2), Cell.Int32(2000)),
        Vector(Cell.Int32(4), Cell.Int32(2001)),
      ),
      tables,
    )
  }

  "BETWEEN with bounds from the joined table" should "agree with DuckDB" in {
    agreePaths(
      "select a.id from a join b on a.id = b.bid where a.x between b.lo and b.hi order by a.id",
      ids(4),
      tables,
    )
    agreePaths(
      "select a.id from a join b on a.id = b.bid where a.x not between b.lo and b.hi order by a.id",
      ids(1, 2),
      tables,
    )
  }

  "BETWEEN inside a CASE" should "agree with DuckDB" in {
    agreePaths(
      "select id, case when x between y - 1 and y * 2 then 1 else 0 end as flag from a order by id",
      List(
        Vector(Cell.Int32(1), Cell.Int32(1)),
        Vector(Cell.Int32(2), Cell.Int32(0)),
        Vector(Cell.Int32(3), Cell.Int32(0)),
        Vector(Cell.Int32(4), Cell.Int32(0)),
        Vector(Cell.Int32(5), Cell.Int32(0)),
        Vector(Cell.Int32(6), Cell.Int32(1)),
        Vector(Cell.Int32(7), Cell.Int32(1)),
      ),
      tables,
    )
  }

  "BETWEEN in the select list" should "agree with DuckDB" in {
    agreePaths(
      "select id, x between 0 and 10 as inrange from a order by id",
      List(
        Vector(Cell.Int32(1), Cell.Bool(true)),
        Vector(Cell.Int32(2), Cell.Bool(true)),
        Vector(Cell.Int32(3), Cell.Null),
        Vector(Cell.Int32(4), Cell.Bool(true)),
        Vector(Cell.Int32(5), Cell.Bool(false)),
        Vector(Cell.Int32(6), Cell.Bool(false)),
        Vector(Cell.Int32(7), Cell.Bool(true)),
      ),
      tables,
    )
  }

  "BETWEEN in HAVING" should "stay refused, in SqlGroup" in {
    // DuckDB returns (0, 1), (5, 3), (null, 1); SqlGroup's HAVING compare does not take a Between.
    refused(
      "select y, count(*) as c from a group by y having min(x) between 0 and 10 order by y",
      "BETWEEN is not supported",
      tables,
    )
  }

  "INT versus BIGINT bounds" should "agree with DuckDB" in {
    agreePaths(
      "select id from a where big between 1000 and 3000 order by id",
      ids(1, 2, 3),
      tables,
    )
    agreePaths(
      "select id from a where big between 999 + 1 and 3000 order by id",
      ids(1, 2, 3),
      tables,
    )
  }

  "an empty input" should "give no rows for a computed BETWEEN" in {
    agreePaths(
      "select id from empty where x between y - 1 and y * 2 order by id",
      List.empty,
      tables,
    )
  }

end TestBetweenComputedBounds1005
