package com.ewoodbury.scarlet.execution

import java.time.LocalDate

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1190: `ORDER BY` over two to four keys mixing `ASC`/`DESC` and `NULLS FIRST`/`NULLS
 * LAST` over int, double, string and date columns, over joins and grouped results, with `LIMIT`,
 * every ordering made total with a final `k` key, through [[SqlQueryCheck.agreePaths]] against the
 * DuckDB oracle. `NULLS LAST` and plain directions agree; every `NULLS FIRST` ordering is refused
 * by name (the `SqlUnion` sort-key refusal from 1000). Single-key `NULLS LAST` and expression
 * orderings are covered by 766 and 877.
 */
final class TestMultiKeyOrder1190 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def day(text: String): Int = LocalDate.parse(text).toEpochDay.toInt

  private def input(name: String, kind: ColumnKind, cells: Vector[Cell]): WideInput =
    WideInput.ofCells(ColumnField(name, kind), cells)

  private val tables: Map[String, Dataset[Row]] = Map(
    "t" -> DatasetPlans.ofColumns(
      Vector(
        input("k", ColumnKind.Int32, Vector(1, 2, 3, 4, 5, 6, 7, 8).map(Cell.Int32.apply)),
        input(
          "n",
          ColumnKind.Int32,
          Vector(
            Cell.Int32(10),
            Cell.Int32(20),
            Cell.Null,
            Cell.Int32(20),
            Cell.Int32(-5),
            Cell.Int32(0),
            Cell.Int32(100),
            Cell.Int32(20),
          ),
        ),
        input(
          "x",
          ColumnKind.Float64,
          Vector(
            Cell.Float64(1.5),
            Cell.Float64(2.0),
            Cell.Null,
            Cell.Float64(2.5),
            Cell.Float64(-1.5),
            Cell.Float64(0.0),
            Cell.Float64(100.25),
            Cell.Float64(2.0),
          ),
        ),
        input(
          "s",
          ColumnKind.Utf8,
          Vector(
            Cell.Utf8("ab"),
            Cell.Utf8("AB"),
            Cell.Utf8("abc"),
            Cell.Utf8("ab"),
            Cell.Utf8(""),
            Cell.Utf8("c"),
            Cell.Utf8("abc"),
            Cell.Null,
          ),
        ),
        input(
          "d",
          ColumnKind.Date,
          Vector(
            Cell.Date(day("2024-02-29")),
            Cell.Date(day("2024-03-01")),
            Cell.Date(day("2023-12-31")),
            Cell.Date(day("2024-01-01")),
            Cell.Null,
            Cell.Date(day("2023-02-28")),
            Cell.Date(day("2024-12-31")),
            Cell.Date(day("2025-01-01")),
          ),
        ),
      ),
      2,
    ),
    "other" -> DatasetPlans.ofColumns(
      Vector(
        input("ok", ColumnKind.Int32, Vector(Cell.Int32(20), Cell.Int32(30), Cell.Int32(99))),
        input("os", ColumnKind.Utf8, Vector(Cell.Utf8("ab"), Cell.Utf8("zz"), Cell.Utf8("ab"))),
      ),
      1,
    ),
    "empty" -> DatasetPlans.ofColumns(
      Vector(
        input("k", ColumnKind.Int32, Vector.empty[Cell]),
        input("n", ColumnKind.Int32, Vector.empty[Cell]),
      ),
      1,
    ),
  )

  private def agree(sql: String, rows: List[Vector[Cell]]): Unit =
    val _ = agreePaths(sql, rows, tables)

  "multi-key order with plain directions" should "match DuckDB" in {
    agree(
      "select k, n, s from t order by n asc, s desc, k",
      List(
        Vector(Cell.Int32(5), Cell.Int32(-5), Cell.Utf8("")),
        Vector(Cell.Int32(6), Cell.Int32(0), Cell.Utf8("c")),
        Vector(Cell.Int32(1), Cell.Int32(10), Cell.Utf8("ab")),
        Vector(Cell.Int32(4), Cell.Int32(20), Cell.Utf8("ab")),
        Vector(Cell.Int32(2), Cell.Int32(20), Cell.Utf8("AB")),
        Vector(Cell.Int32(8), Cell.Int32(20), Cell.Null),
        Vector(Cell.Int32(7), Cell.Int32(100), Cell.Utf8("abc")),
        Vector(Cell.Int32(3), Cell.Null, Cell.Utf8("abc")),
      ),
    )
    agree(
      "select k, x, n from t order by x asc nulls last, n desc, k",
      List(
        Vector(Cell.Int32(5), Cell.Float64(-1.5), Cell.Int32(-5)),
        Vector(Cell.Int32(6), Cell.Float64(0.0), Cell.Int32(0)),
        Vector(Cell.Int32(1), Cell.Float64(1.5), Cell.Int32(10)),
        Vector(Cell.Int32(2), Cell.Float64(2.0), Cell.Int32(20)),
        Vector(Cell.Int32(8), Cell.Float64(2.0), Cell.Int32(20)),
        Vector(Cell.Int32(4), Cell.Float64(2.5), Cell.Int32(20)),
        Vector(Cell.Int32(7), Cell.Float64(100.25), Cell.Int32(100)),
        Vector(Cell.Int32(3), Cell.Null, Cell.Null),
      ),
    )
    /* DuckDB reads bare DATE back as an int day count, so pin Scarlet's Date values with
     * samePaths. */
    val (dateRows, _) = samePaths("select k, d, s from t order by d desc nulls last, k", tables)
    dateRows shouldBe List(
      Vector(Cell.Int32(8), Cell.Date(day("2025-01-01")), Cell.Null),
      Vector(Cell.Int32(7), Cell.Date(day("2024-12-31")), Cell.Utf8("abc")),
      Vector(Cell.Int32(2), Cell.Date(day("2024-03-01")), Cell.Utf8("AB")),
      Vector(Cell.Int32(1), Cell.Date(day("2024-02-29")), Cell.Utf8("ab")),
      Vector(Cell.Int32(4), Cell.Date(day("2024-01-01")), Cell.Utf8("ab")),
      Vector(Cell.Int32(3), Cell.Date(day("2023-12-31")), Cell.Utf8("abc")),
      Vector(Cell.Int32(6), Cell.Date(day("2023-02-28")), Cell.Utf8("c")),
      Vector(Cell.Int32(5), Cell.Null, Cell.Utf8("")),
    )
  }

  "multi-key order with NULLS LAST" should "match DuckDB" in {
    agree(
      "select k, n from t order by n desc nulls last, k",
      List(
        Vector(Cell.Int32(7), Cell.Int32(100)),
        Vector(Cell.Int32(2), Cell.Int32(20)),
        Vector(Cell.Int32(4), Cell.Int32(20)),
        Vector(Cell.Int32(8), Cell.Int32(20)),
        Vector(Cell.Int32(1), Cell.Int32(10)),
        Vector(Cell.Int32(6), Cell.Int32(0)),
        Vector(Cell.Int32(5), Cell.Int32(-5)),
        Vector(Cell.Int32(3), Cell.Null),
      ),
    )
    agree(
      "select k, n from t order by n asc nulls last, k limit 3",
      List(
        Vector(Cell.Int32(5), Cell.Int32(-5)),
        Vector(Cell.Int32(6), Cell.Int32(0)),
        Vector(Cell.Int32(1), Cell.Int32(10)),
      ),
    )
    agree(
      "select k, n, x, s from t order by n desc, x asc nulls last, k",
      List(
        Vector(Cell.Int32(7), Cell.Int32(100), Cell.Float64(100.25), Cell.Utf8("abc")),
        Vector(Cell.Int32(2), Cell.Int32(20), Cell.Float64(2.0), Cell.Utf8("AB")),
        Vector(Cell.Int32(8), Cell.Int32(20), Cell.Float64(2.0), Cell.Null),
        Vector(Cell.Int32(4), Cell.Int32(20), Cell.Float64(2.5), Cell.Utf8("ab")),
        Vector(Cell.Int32(1), Cell.Int32(10), Cell.Float64(1.5), Cell.Utf8("ab")),
        Vector(Cell.Int32(6), Cell.Int32(0), Cell.Float64(0.0), Cell.Utf8("c")),
        Vector(Cell.Int32(5), Cell.Int32(-5), Cell.Float64(-1.5), Cell.Utf8("")),
        Vector(Cell.Int32(3), Cell.Null, Cell.Null, Cell.Utf8("abc")),
      ),
    )
  }

  "multi-key order over grouped results" should "match DuckDB" in {
    agree(
      "select s, count(*) as c from t group by s order by c desc, s asc nulls last",
      List(
        Vector(Cell.Utf8("ab"), Cell.Int64(2L)),
        Vector(Cell.Utf8("abc"), Cell.Int64(2L)),
        Vector(Cell.Utf8(""), Cell.Int64(1L)),
        Vector(Cell.Utf8("AB"), Cell.Int64(1L)),
        Vector(Cell.Utf8("c"), Cell.Int64(1L)),
        Vector(Cell.Null, Cell.Int64(1L)),
      ),
    )
    agree(
      "select n, count(*) as c from t group by n order by n asc nulls last, c desc",
      List(
        Vector(Cell.Int32(-5), Cell.Int64(1L)),
        Vector(Cell.Int32(0), Cell.Int64(1L)),
        Vector(Cell.Int32(10), Cell.Int64(1L)),
        Vector(Cell.Int32(20), Cell.Int64(3L)),
        Vector(Cell.Int32(100), Cell.Int64(1L)),
        Vector(Cell.Null, Cell.Int64(1L)),
      ),
    )
  }

  "multi-key order over a join" should "match DuckDB" in {
    agree(
      "select t.k, t.n from t join other on t.n = other.ok order by t.n asc, t.k",
      List(
        Vector(Cell.Int32(2), Cell.Int32(20)),
        Vector(Cell.Int32(4), Cell.Int32(20)),
        Vector(Cell.Int32(8), Cell.Int32(20)),
      ),
    )
    agree(
      "select t.k, t.n, t.s from t join other on t.n = other.ok order by t.n desc nulls last, t.s asc, t.k",
      List(
        Vector(Cell.Int32(2), Cell.Int32(20), Cell.Utf8("AB")),
        Vector(Cell.Int32(4), Cell.Int32(20), Cell.Utf8("ab")),
        Vector(Cell.Int32(8), Cell.Int32(20), Cell.Null),
      ),
    )
  }

  "NULLS FIRST in any key" should "be refused by name" in {
    // DuckDB puts the NULL rows first in each of these; Scarlet refuses NULLS FIRST.
    refusedAtCollect(
      "select k, n from t order by n asc nulls first, k",
      "ORDER BY is not supported",
      tables,
    )
    refusedAtCollect(
      "select k, n, x, s from t order by n desc nulls first, x asc nulls last, k",
      "ORDER BY is not supported",
      tables,
    )
    refusedAtCollect(
      "select k, n, x, s, d from t order by s asc, n desc nulls first, d asc nulls last, k",
      "ORDER BY is not supported",
      tables,
    )
    refusedAtCollect(
      "select k, d, s from t order by d desc nulls first, s asc nulls last, k",
      "ORDER BY is not supported",
      tables,
    )
    refusedAtCollect(
      "select k, n from t order by n desc nulls first, k limit 4",
      "ORDER BY is not supported",
      tables,
    )
    refusedAtCollect(
      "select k, x, n from t order by x asc nulls last, n desc nulls first, k",
      "ORDER BY is not supported",
      tables,
    )
    refusedAtCollect(
      "select k, s, n from t order by s desc nulls first, n asc, k limit 5",
      "ORDER BY is not supported",
      tables,
    )
    refusedAtCollect(
      "select k, n from empty order by n asc nulls first, k",
      "ORDER BY is not supported",
      tables,
    )
  }
