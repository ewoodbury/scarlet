package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}

/**
 * `COUNT(DISTINCT ...)` combined with plain aggregates over joins, `WHERE` filters, one- and
 * two-key `GROUP BY`, and `HAVING`, verified with [[SqlQueryCheck.agreePaths]] against DuckDB.
 * `SUM(DISTINCT ...)` and `AVG(DISTINCT ...)` are refused by name in `SqlConvert`, and a `Float64`
 * distinct key is refused in `SqlGroup`; both are pinned here.
 */
final class TestDistinctAggregatesCombined1030
    extends AnyFlatSpec
    with SqlBatch
    with SqlQueryCheck:

  private def input(name: String, kind: ColumnKind, cells: Vector[Cell]): WideInput =
    WideInput.ofCells(ColumnField(name, kind), cells)

  private val s: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      input("k", ColumnKind.Int32, Vector(1, 1, 2, 2, 3, 3).map(Cell.Int32.apply)),
      input("g", ColumnKind.Utf8, Vector("a", "a", "b", "b", "c", "c").map(Cell.Utf8.apply)),
      input(
        "v",
        ColumnKind.Int32,
        Vector(
          Cell.Int32(10),
          Cell.Int32(20),
          Cell.Int32(20),
          Cell.Int32(30),
          Cell.Null,
          Cell.Int32(30),
        ),
      ),
      input(
        "w",
        ColumnKind.Int64,
        Vector(
          Cell.Int64(100L),
          Cell.Int64(200L),
          Cell.Int64(200L),
          Cell.Int64(300L),
          Cell.Int64(300L),
          Cell.Int64(400L),
        ),
      ),
      input(
        "f",
        ColumnKind.Float64,
        Vector(
          Cell.Float64(1.5),
          Cell.Float64(1.5),
          Cell.Float64(2.5),
          Cell.Float64(2.5),
          Cell.Float64(3.5),
          Cell.Float64(3.5),
        ),
      ),
    ),
    2,
  )

  private val t: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      input("tk", ColumnKind.Int32, Vector(1, 2, 4).map(Cell.Int32.apply)),
      input("m", ColumnKind.Int32, Vector(7, 8, 9).map(Cell.Int32.apply)),
    ),
    1,
  )

  private val empty: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("k", Array.empty[Int]),
      WideInput.ints("v", Array.empty[Int]),
      WideInput.ints("w", Array.empty[Int]),
    ),
    1,
  )

  private val tables: Map[String, Dataset[Row]] = Map("s" -> s, "t" -> t, "empty" -> empty)

  "COUNT(DISTINCT) beside plain aggregates" should "agree with DuckDB" in {
    agreePaths(
      "select k, count(*), count(distinct v), sum(v), avg(f) from s group by k order by k",
      List(
        Vector(Cell.Int32(1), Cell.Int64(2L), Cell.Int64(2L), Cell.Int64(30L), Cell.Float64(1.5)),
        Vector(Cell.Int32(2), Cell.Int64(2L), Cell.Int64(2L), Cell.Int64(50L), Cell.Float64(2.5)),
        Vector(Cell.Int32(3), Cell.Int64(2L), Cell.Int64(1L), Cell.Int64(30L), Cell.Float64(3.5)),
      ),
      tables,
    )
  }

  "COUNT(DISTINCT) on a two-key GROUP BY" should "agree with DuckDB" in {
    agreePaths(
      "select k, g, count(distinct v), sum(w) from s group by k, g order by k, g",
      List(
        Vector(Cell.Int32(1), Cell.Utf8("a"), Cell.Int64(2L), Cell.Int64(300L)),
        Vector(Cell.Int32(2), Cell.Utf8("b"), Cell.Int64(2L), Cell.Int64(500L)),
        Vector(Cell.Int32(3), Cell.Utf8("c"), Cell.Int64(1L), Cell.Int64(700L)),
      ),
      tables,
    )
  }

  "COUNT(DISTINCT) on an Int64 column" should "agree with DuckDB" in {
    agreePaths(
      "select k, count(distinct w), sum(v) from s group by k order by k",
      List(
        Vector(Cell.Int32(1), Cell.Int64(2L), Cell.Int64(30L)),
        Vector(Cell.Int32(2), Cell.Int64(2L), Cell.Int64(50L)),
        Vector(Cell.Int32(3), Cell.Int64(2L), Cell.Int64(30L)),
      ),
      tables,
    )
  }

  "COUNT(DISTINCT) with a WHERE filter" should "agree with DuckDB" in {
    agreePaths(
      "select k, count(distinct v), sum(v) from s where v is not null group by k order by k",
      List(
        Vector(Cell.Int32(1), Cell.Int64(2L), Cell.Int64(30L)),
        Vector(Cell.Int32(2), Cell.Int64(2L), Cell.Int64(50L)),
        Vector(Cell.Int32(3), Cell.Int64(1L), Cell.Int64(30L)),
      ),
      tables,
    )
  }

  "COUNT(DISTINCT) in HAVING" should "stay refused by name" in {
    // DuckDB returns k 1 and 2; SqlGroup counts the select-list and HAVING distincts together
    // and allows only one per group.
    refused(
      "select k, count(distinct v) as d from s group by k having count(distinct v) > 1 order by k",
      "a group has one distinct count",
      tables,
    )
  }

  "COUNT(DISTINCT) over an inner join" should "agree with DuckDB" in {
    agreePaths(
      "select s.k, count(distinct t.m), sum(s.v) from s join t on t.tk = s.k group by s.k order by s.k",
      List(
        Vector(Cell.Int32(1), Cell.Int64(1L), Cell.Int64(30L)),
        Vector(Cell.Int32(2), Cell.Int64(1L), Cell.Int64(50L)),
      ),
      tables,
    )
  }

  "COUNT(DISTINCT) over a left join" should "agree with DuckDB" in {
    agreePaths(
      "select s.k, count(distinct t.m), sum(s.v) from s left join t on t.tk = s.k group by s.k order by s.k",
      List(
        Vector(Cell.Int32(1), Cell.Int64(1L), Cell.Int64(30L)),
        Vector(Cell.Int32(2), Cell.Int64(1L), Cell.Int64(50L)),
        Vector(Cell.Int32(3), Cell.Int64(0L), Cell.Int64(30L)),
      ),
      tables,
    )
  }

  "COUNT(DISTINCT) on an empty input" should "give no rows" in {
    agreePaths(
      "select k, count(distinct v), sum(v) from empty group by k order by k",
      List.empty[Vector[Cell]],
      tables,
    )
  }

  "two COUNT(DISTINCT) in one group" should "stay refused by name" in {
    // DuckDB returns one row per group with both distinct counts; SqlGroup allows one.
    refused(
      "select k, count(distinct v), count(distinct w) from s group by k order by k",
      "a group has one distinct count",
      tables,
    )
  }

  "SUM(DISTINCT)" should "stay refused by name" in {
    // DuckDB returns 30, 50, 30 for the groups; SqlConvert takes only count(distinct).
    refused(
      "select k, sum(distinct v) from s group by k order by k",
      "sum(distinct) is not supported",
      tables,
    )
  }

  "AVG(DISTINCT)" should "stay refused by name" in {
    // DuckDB returns 15.0, 25.0, 30.0 for the groups; SqlConvert takes only count(distinct).
    refused(
      "select k, avg(distinct v) from s group by k order by k",
      "avg(distinct) is not supported",
      tables,
    )
  }

  "COUNT(DISTINCT) on a Float64 column" should "stay refused by name" in {
    // DuckDB returns 1 per group; SqlGroup's distinctKind takes no Float64.
    refused(
      "select k, count(distinct f) from s group by k order by k",
      "distinct of Float64 is not supported",
      tables,
    )
  }

end TestDistinctAggregatesCombined1030
