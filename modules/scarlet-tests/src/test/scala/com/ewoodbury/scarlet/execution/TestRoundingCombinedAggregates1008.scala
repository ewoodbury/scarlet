package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * `ROUND` and `TRUNC` combined with aggregates, joins, grouping expressions, `HAVING`, and
 * `CASE`, verified with [[SqlQueryCheck.agreePaths]] (optimize on/off, row path, DuckDB oracle).
 * Float inputs are dyadic (multiples of 0.25) so sums and rounded results are exactly
 * representable; decimal inputs are `Decimal(8, 2)`.
 */
final class TestRoundingCombinedAggregates1008 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def input(name: String, kind: ColumnKind, cells: Vector[Cell]): WideInput =
    WideInput.ofCells(ColumnField(name, kind), cells)

  private val m: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      input("id", ColumnKind.Int32, Vector(1, 2, 3, 4, 5, 6, 7, 8).map(Cell.Int32.apply)),
      input(
        "g",
        ColumnKind.Int32,
        Vector(
          Cell.Int32(1),
          Cell.Int32(1),
          Cell.Int32(1),
          Cell.Int32(2),
          Cell.Int32(2),
          Cell.Int32(2),
          Cell.Null,
          Cell.Int32(1),
        ),
      ),
      input(
        "x",
        ColumnKind.Float64,
        Vector(
          Cell.Float64(2.5),
          Cell.Float64(-2.5),
          Cell.Float64(1.25),
          Cell.Float64(0.5),
          Cell.Null,
          Cell.Float64(4.5),
          Cell.Float64(-0.5),
          Cell.Float64(2.25),
        ),
      ),
      input(
        "xi",
        ColumnKind.Int32,
        Vector(
          Cell.Int32(10),
          Cell.Int32(-10),
          Cell.Int32(3),
          Cell.Int32(5),
          Cell.Null,
          Cell.Int32(7),
          Cell.Int32(-3),
          Cell.Int32(1),
        ),
      ),
      input(
        "dec",
        ColumnKind.Decimal(8, 2),
        Vector(
          Cell.Decimal(8, 2, 250L),
          Cell.Decimal(8, 2, -250L),
          Cell.Decimal(8, 2, 125L),
          Cell.Decimal(8, 2, 5L),
          Cell.Decimal(8, 2, -5L),
          Cell.Null,
          Cell.Decimal(8, 2, 100L),
          Cell.Decimal(8, 2, 25L),
        ),
      ),
    ),
    2,
  )

  private val n: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      input("nid", ColumnKind.Int32, Vector(1, 2, 3, 4).map(Cell.Int32.apply)),
      input("g", ColumnKind.Int32, Vector(1, 1, 2, 3).map(Cell.Int32.apply)),
      input("v", ColumnKind.Int32, Vector(4, 6, 10, 2).map(Cell.Int32.apply)),
      input(
        "vf",
        ColumnKind.Float64,
        Vector(
          Cell.Float64(1.5),
          Cell.Float64(2.5),
          Cell.Float64(0.5),
          Cell.Float64(3.5),
        ),
      ),
    ),
    2,
  )

  private val empty: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array.empty[Int]),
      WideInput.nullableInts("g", Array.empty[Int], Array.empty[Boolean]),
      WideInput.nullableDoubles("x", Array.empty[Double], Array.empty[Boolean]),
      WideInput.nullableInts("xi", Array.empty[Int], Array.empty[Boolean]),
      WideInput.nullableDecimals("dec", 8, 2, Array.empty[Long], Array.empty[Boolean]),
    ),
    1,
  )

  private val tables: Map[String, Dataset[Row]] = Map("m" -> m, "n" -> n, "empty" -> empty)

  "ROUND of an integer aggregate" should "stay refused, in SqlExpr" in {
    // DuckDB returns 13; SqlExpr does not place an aggregate argument.
    refused("select round(sum(xi), 1) as s from m", "that function is not supported", tables)
  }

  "ROUND of a float aggregate" should "stay refused, in SqlExpr" in {
    // DuckDB returns 8.0; SqlExpr does not place an aggregate argument.
    refused("select round(sum(x), 1) as s from m", "that function is not supported", tables)
  }

  "TRUNC of an average aggregate" should "stay refused, in SqlExpr" in {
    // DuckDB returns 1.0; SqlExpr does not place an aggregate argument.
    refused("select trunc(avg(xi), 0) as s from m", "that function is not supported", tables)
  }

  "ROUND of a grouped sum to tens" should "stay refused, in SqlGroup" in {
    // DuckDB returns (1, 0), (2, 10), (null, 0); SqlGroup lists only plain aggregates.
    refused(
      "select g, round(sum(xi), -1) as s from m group by g order by g",
      "a grouped select lists the keys",
      tables,
    )
  }

  "ROUND of a joined aggregate" should "stay refused, in SqlExpr" in {
    // DuckDB returns 80; SqlExpr does not place an aggregate argument.
    refused(
      "select round(sum(m.xi + n.v), 1) as s from m join n on m.g = n.g",
      "that function is not supported",
      tables,
    )
  }

  "ROUND of a float joined aggregate" should "stay refused, in SqlExpr" in {
    // DuckDB returns 29.5; SqlExpr does not place an aggregate argument.
    refused(
      "select round(sum(m.x + n.vf), 1) as s from m join n on m.g = n.g",
      "that function is not supported",
      tables,
    )
  }

  "ROUND as a grouping expression over a derived table" should "agree with DuckDB" in {
    agreePaths(
      "select g, rx, count(*) as c from (select g, round(xi, -1) as rx from m) d group by g, rx order by g, rx",
      List(
        Vector(Cell.Int32(1), Cell.Int32(-10), Cell.Int64(1L)),
        Vector(Cell.Int32(1), Cell.Int32(0), Cell.Int64(2L)),
        Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int64(1L)),
        Vector(Cell.Int32(2), Cell.Int32(10), Cell.Int64(2L)),
        Vector(Cell.Int32(2), Cell.Null, Cell.Int64(1L)),
        Vector(Cell.Null, Cell.Int32(0), Cell.Int64(1L)),
      ),
      tables,
    )
  }

  "ROUND of a float as a grouping expression" should "stay refused, in SqlConvert" in {
    // DuckDB groups on the rounded floats; group keys of Float64 are refused by name.
    refused(
      "select g, rx, count(*) as c from (select g, round(x, 0) as rx from m) d group by g, rx order by g, rx",
      "group key Float64 is not supported",
      tables,
    )
  }

  "ROUND of integers to tens, halves away from zero" should "agree with DuckDB" in {
    agreePaths(
      "select id, round(xi, -1) as r from m order by id",
      List(
        Vector(Cell.Int32(1), Cell.Int32(10)),
        Vector(Cell.Int32(2), Cell.Int32(-10)),
        Vector(Cell.Int32(3), Cell.Int32(0)),
        Vector(Cell.Int32(4), Cell.Int32(10)),
        Vector(Cell.Int32(5), Cell.Null),
        Vector(Cell.Int32(6), Cell.Int32(10)),
        Vector(Cell.Int32(7), Cell.Int32(0)),
        Vector(Cell.Int32(8), Cell.Int32(0)),
      ),
      tables,
    )
  }

  "TRUNC nested inside ROUND" should "agree with DuckDB" in {
    agreePaths(
      "select id, trunc(round(x, 1), 0) as r from m order by id",
      List(
        Vector(Cell.Int32(1), Cell.Float64(2.0)),
        Vector(Cell.Int32(2), Cell.Float64(-2.0)),
        Vector(Cell.Int32(3), Cell.Float64(1.0)),
        Vector(Cell.Int32(4), Cell.Float64(0.0)),
        Vector(Cell.Int32(5), Cell.Null),
        Vector(Cell.Int32(6), Cell.Float64(4.0)),
        Vector(Cell.Int32(7), Cell.Float64(0.0)),
        Vector(Cell.Int32(8), Cell.Float64(2.0)),
      ),
      tables,
    )
  }

  "ROUND nested inside TRUNC" should "agree with DuckDB" in {
    agreePaths(
      "select id, round(trunc(x, 1), 0) as r from m order by id",
      List(
        Vector(Cell.Int32(1), Cell.Float64(3.0)),
        Vector(Cell.Int32(2), Cell.Float64(-3.0)),
        Vector(Cell.Int32(3), Cell.Float64(1.0)),
        Vector(Cell.Int32(4), Cell.Float64(1.0)),
        Vector(Cell.Int32(5), Cell.Null),
        Vector(Cell.Int32(6), Cell.Float64(5.0)),
        Vector(Cell.Int32(7), Cell.Float64(-1.0)),
        Vector(Cell.Int32(8), Cell.Float64(2.0)),
      ),
      tables,
    )
  }

  "a TRUNC of an average in HAVING" should "stay refused, in SqlGroup" in {
    // DuckDB returns (1, 4), (2, 3); SqlGroup's HAVING compare takes no function of an aggregate.
    refused(
      "select g, count(*) as c from m group by g having trunc(avg(xi), 0) > 0 order by g",
      "that SQL syntax is not supported",
      tables,
    )
  }

  "ROUND in a CASE" should "agree with DuckDB" in {
    agreePaths(
      "select id, case when round(x, 0) > 1 then 1 else 0 end as flag from m order by id",
      List(
        Vector(Cell.Int32(1), Cell.Int32(1)),
        Vector(Cell.Int32(2), Cell.Int32(0)),
        Vector(Cell.Int32(3), Cell.Int32(0)),
        Vector(Cell.Int32(4), Cell.Int32(0)),
        Vector(Cell.Int32(5), Cell.Int32(0)),
        Vector(Cell.Int32(6), Cell.Int32(1)),
        Vector(Cell.Int32(7), Cell.Int32(0)),
        Vector(Cell.Int32(8), Cell.Int32(1)),
      ),
      tables,
    )
  }

  "ROUND of a decimal" should "keep precision at a capped scale" in {
    agreePaths(
      "select id, round(dec, 1) as r from m order by id",
      List(
        Vector(Cell.Int32(1), Cell.Decimal(8, 1, 25L)),
        Vector(Cell.Int32(2), Cell.Decimal(8, 1, -25L)),
        Vector(Cell.Int32(3), Cell.Decimal(8, 1, 13L)),
        Vector(Cell.Int32(4), Cell.Decimal(8, 1, 1L)),
        Vector(Cell.Int32(5), Cell.Decimal(8, 1, -1L)),
        Vector(Cell.Int32(6), Cell.Null),
        Vector(Cell.Int32(7), Cell.Decimal(8, 1, 10L)),
        Vector(Cell.Int32(8), Cell.Decimal(8, 1, 3L)),
      ),
      tables,
    )
  }

  "TRUNC of a decimal to whole numbers" should "agree with DuckDB" in {
    agreePaths(
      "select id, trunc(dec, 0) as r from m order by id",
      List(
        Vector(Cell.Int32(1), Cell.Decimal(8, 0, 2L)),
        Vector(Cell.Int32(2), Cell.Decimal(8, 0, -2L)),
        Vector(Cell.Int32(3), Cell.Decimal(8, 0, 1L)),
        Vector(Cell.Int32(4), Cell.Decimal(8, 0, 0L)),
        Vector(Cell.Int32(5), Cell.Decimal(8, 0, 0L)),
        Vector(Cell.Int32(6), Cell.Null),
        Vector(Cell.Int32(7), Cell.Decimal(8, 0, 1L)),
        Vector(Cell.Int32(8), Cell.Decimal(8, 0, 0L)),
      ),
      tables,
    )
  }

  "ROUND of a decimal aggregate" should "stay refused, in SqlExpr" in {
    // DuckDB returns Decimal(8, 1, 25); SqlExpr does not place an aggregate argument.
    refused("select round(sum(dec), 1) as s from m", "that function is not supported", tables)
  }

  "a NULL row" should "give NULL results" in {
    agreePaths(
      "select round(x, 1) as r, trunc(x, 0) as t from m where id = 5",
      List(Vector(Cell.Null, Cell.Null)),
      tables,
    )
  }

  "an empty input" should "give no rows" in {
    agreePaths("select id, round(x, 1) as r from empty order by id", List.empty[Vector[Cell]], tables)
  }

end TestRoundingCombinedAggregates1008
