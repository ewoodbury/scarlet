package com.ewoodbury.scarlet.execution

import java.time.LocalDate

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}

/**
 * Constant arithmetic in filter bounds on a joined table (assignment 1218): `between 1999 and 1999
 * + 2`, `x > 10 * 2`, and a date literal plus an interval, on either side of a join and in `WHERE`
 * and `ON`. The bounds fold to constants before planning, so the pushed single-side filters stay
 * literal filters. Every query is checked against DuckDB through [[SqlQueryCheck.duckPaths]].
 */
final class TestSqlComputedJoinFilters1218 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def day(text: String): Int = LocalDate.parse(text).toEpochDay.toInt

  private def input(name: String, kind: ColumnKind, cells: Vector[Cell]): WideInput =
    WideInput.ofCells(ColumnField(name, kind), cells)

  private val dec: ColumnKind = ColumnKind.Decimal(10, 2)

  private val d: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      input(
        "y",
        ColumnKind.Int32,
        Vector(1998, 1999, 2000, 2001, 2002, 2003).map(Cell.Int32.apply),
      ),
      input("id", ColumnKind.Int32, Vector(1, 2, 3, 4, 5, 6).map(Cell.Int32.apply)),
    ),
    2,
  )

  private val m: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      input("id", ColumnKind.Int32, Vector(1, 2, 3, 4, 5, 6).map(Cell.Int32.apply)),
      input("amt", ColumnKind.Int32, Vector(5, 15, 25, 35, 45, 55).map(Cell.Int32.apply)),
      input(
        "dt",
        ColumnKind.Date,
        Vector(
          Cell.Date(day("1999-12-31")),
          Cell.Date(day("2000-01-01")),
          Cell.Date(day("2000-06-01")),
          Cell.Date(day("2001-01-01")),
          Cell.Date(day("2002-01-01")),
          Cell.Date(day("2003-01-01")),
        ),
      ),
    ),
    2,
  )

  private val prices: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      input("id", ColumnKind.Int32, Vector(1, 2, 3, 4, 5, 6).map(Cell.Int32.apply)),
      input(
        "amt",
        dec,
        Vector(500L, 1500L, 2500L, 3500L, 4500L, 5500L).map(unscaled =>
          Cell.Decimal(10, 2, unscaled),
        ),
      ),
    ),
    2,
  )

  private val big: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      input("k", ColumnKind.Int32, Vector.tabulate(131073)(i => Cell.Int32(i % 4))),
      input("id", ColumnKind.Int32, Vector.tabulate(131073)(i => Cell.Int32(i))),
    ),
    2,
  )

  private val small: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      input("k", ColumnKind.Int32, Vector(0, 1, 2, 3).map(Cell.Int32.apply)),
      input("label", ColumnKind.Utf8, Vector("a", "b", "c", "d").map(Cell.Utf8.apply)),
    ),
    2,
  )

  private val tables: Map[String, Dataset[Row]] =
    Map("d" -> d, "m" -> m, "prices" -> prices, "big" -> big, "small" -> small)

  private def agree(sql: String): Unit =
    val _ = duckPaths(sql, tables)

  "int BETWEEN with a computed bound" should "match DuckDB on the left side" in {
    agree(
      "select d.y, m.amt from d join m on d.id = m.id where d.y between 1999 and 1999 + 2 order by d.y, m.amt",
    )
  }

  it should "match DuckDB on the right side" in {
    agree(
      "select d.y, m.amt from d join m on d.id = m.id where m.amt between 10 * 2 and 10 * 4 order by d.y, m.amt",
    )
  }

  "a computed comparison bound" should "match DuckDB in WHERE" in {
    agree(
      "select d.y, m.amt from d join m on d.id = m.id where m.amt > 10 * 2 order by d.y, m.amt",
    )
    agree(
      "select d.y, m.amt from d join m on d.id = m.id where d.y < 1999 + 2 order by d.y, m.amt",
    )
  }

  it should "match DuckDB in ON" in {
    agree(
      "select d.y, m.amt from d join m on d.id = m.id and m.amt between 10 * 2 and 10 * 4 order by d.y, m.amt",
    )
    agree(
      "select d.y, m.amt from d join m on d.id = m.id and d.y between 1999 and 1999 + 2 order by d.y, m.amt",
    )
  }

  it should "match DuckDB in a left join ON" in {
    agree("select d.y, m.amt from d left join m on d.id = m.id and m.amt > 10 * 2 order by d.y")
  }

  "decimal BETWEEN with a computed bound" should "match DuckDB" in {
    agree(
      "select d.id, prices.amt from d join prices on d.id = prices.id where prices.amt between 10.00 * 2 and 10.00 * 4 order by d.id",
    )
  }

  "a computed decimal comparison bound" should "match DuckDB" in {
    agree(
      "select d.id, prices.amt from d join prices on d.id = prices.id where prices.amt > 10.00 * 2 order by d.id",
    )
    agree(
      "select d.id, prices.amt from d join prices on d.id = prices.id where prices.amt between 20.00 - 5.00 and 20.00 + 20.00 order by d.id",
    )
  }

  "a date comparison with an interval bound" should "match DuckDB" in {
    agree(
      "select d.y, m.amt from d join m on d.id = m.id where m.dt >= date '2000-01-01' + interval 1 year order by d.id",
    )
    agree(
      "select d.y, m.amt from d join m on d.id = m.id where m.dt between date '2000-01-01' and date '2000-01-01' + interval 6 months order by d.id",
    )
  }

  "a computed bound over more than 131,072 rows" should "match DuckDB" in {
    agree(
      "select big.id, big.k, small.label from big join small on big.k = small.k where big.k between 1 and 1 + 2 order by big.id limit 10",
    )
  }

  "a computed bound in a grouped count over more than 131,072 rows" should "match DuckDB" in {
    agree(
      "select big.k, count(*) as c from big join small on big.k = small.k where big.k between 1 and 1 + 2 group by big.k order by big.k",
    )
  }
