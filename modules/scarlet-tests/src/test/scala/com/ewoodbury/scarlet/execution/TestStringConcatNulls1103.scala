package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 1103: `||` and `CONCAT` over strings, NULLs, integers, doubles and dates, and the
 * results in `WHERE`, `GROUP BY`, `ORDER BY` and on an empty input. Every agreeing query runs
 * through [[SqlQueryCheck.duckPaths]]: optimize on and off, the row path, and the DuckDB oracle.
 *
 * Floating-point and date operands are pinned as refusals, named after the operand kind, and
 * `GROUP BY` over a concatenation is pinned as a refusal. DuckDB expected rows for the refused
 * shapes are recorded in the assignment's `## Results`.
 */
final class TestStringConcatNulls1103 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def day(text: String): Int = java.time.LocalDate.parse(text).toEpochDay.toInt

  private def input(name: String, kind: ColumnKind, cells: Vector[Cell]): WideInput =
    WideInput.ofCells(ColumnField(name, kind), cells)

  private val tables: Map[String, Dataset[Row]] = Map(
    "t" -> DatasetPlans.ofColumns(
      Vector(
        input("k", ColumnKind.Int32, Vector(1, 2, 3, 4, 5, 6, 7, 8).map(Cell.Int32.apply)),
        input(
          "s",
          ColumnKind.Utf8,
          Vector(
            Cell.Utf8("ab"),
            Cell.Utf8(""),
            Cell.Null,
            Cell.Utf8("xy"),
            Cell.Utf8("ab"),
            Cell.Utf8("longer"),
            Cell.Null,
            Cell.Utf8("z"),
          ),
        ),
        input(
          "n",
          ColumnKind.Int32,
          Vector(
            Cell.Int32(1),
            Cell.Int32(22),
            Cell.Int32(333),
            Cell.Null,
            Cell.Int32(1),
            Cell.Int32(-5),
            Cell.Int32(0),
            Cell.Null,
          ),
        ),
        input(
          "f",
          ColumnKind.Float64,
          Vector(
            Cell.Float64(1.5),
            Cell.Float64(2.0),
            Cell.Null,
            Cell.Float64(0.25),
            Cell.Float64(1.5),
            Cell.Float64(-3.75),
            Cell.Float64(100.0),
            Cell.Null,
          ),
        ),
        input(
          "d",
          ColumnKind.Date,
          Vector(
            Cell.Date(day("2024-02-29")),
            Cell.Date(day("1970-01-01")),
            Cell.Null,
            Cell.Date(day("1969-12-31")),
            Cell.Date(day("2024-02-29")),
            Cell.Date(day("2025-01-01")),
            Cell.Null,
            Cell.Date(day("2023-12-31")),
          ),
        ),
      ),
      1,
    ),
    "empty" -> DatasetPlans.ofColumns(
      Vector(
        input("k", ColumnKind.Int32, Vector.empty),
        input("s", ColumnKind.Utf8, Vector.empty),
        input("n", ColumnKind.Int32, Vector.empty),
        input("f", ColumnKind.Float64, Vector.empty),
        input("d", ColumnKind.Date, Vector.empty),
      ),
      1,
    ),
  )

  private def agree(sql: String): Unit =
    val (scarlet, _) = duckPaths(sql, tables)
    val _ = scarlet

  "`||` over strings" should "join, NULLs propagating" in {
    agree("select k, s || '-' || s as c from t order by k")
    agree("select k, '' || s as c from t order by k")
    agree("select k, s || null as c from t order by k")
  }

  "`||` over integers" should "render the integer, NULLs propagating" in {
    agree("select k, s || n as c from t order by k")
    agree("select k, n || '' as c from t order by k")
    agree("select k, s || n as c from t where n is null order by k")
  }

  "`CONCAT` over strings and integers" should "join, NULL arguments skipping" in {
    agree("select k, concat(s, '-', n) as c from t order by k")
    agree("select k, concat(s, '-', s) as c from t order by k")
    agree("select k, concat(s, null) as c from t order by k")
    agree("select k, concat('x') as c from t order by k")
  }

  "a concatenation in ORDER BY" should "order by the joined text" in {
    agree("select k, s || n as c from t order by s || n")
  }

  "a concatenation over an empty input" should "return no rows" in {
    agree("select k, s || '-' || s as c from empty order by k")
  }

  "`||` over a double" should "be refused by name" in {
    // DuckDB returns (1, 1.5), (2, 2.0), (3, NULL), (4, 0.25), (5, 1.5), (6, -3.75),
    // (7, 100.0), (8, NULL).
    refused("select k, f || '' as c from t order by k", "|| of Float64 is not supported", tables)
    refused(
      "select k, s || '' || n || '' || f as c from t order by k",
      "|| of Float64 is not supported",
      tables,
    )
  }

  "`CONCAT` with a double" should "be refused by name" in {
    // DuckDB returns (1, ab11.5), (2, 222.0), (3, 333), (4, xy0.25), (5, ab11.5),
    // (6, longer-5-3.75), (7, 0100.0), (8, z).
    refused(
      "select k, concat(s, n, f) as c from t order by k",
      "concat of Float64 is not supported",
      tables,
    )
  }

  "`||` over a date" should "be refused by name" in {
    // DuckDB returns (1, 2024-02-29), (2, 1970-01-01), (3, NULL), (4, 1969-12-31),
    // (5, 2024-02-29), (6, 2025-01-01), (7, NULL), (8, 2023-12-31).
    refused("select k, d || '' as c from t order by k", "|| of Date is not supported", tables)
  }

  "`CONCAT` with a date" should "be refused by name" in {
    // DuckDB returns (1, '2024-02-29 1'), (2, '1970-01-01 22'), (3, ' 333'),
    // (4, '1969-12-31 '), (5, '2024-02-29 1'), (6, '2025-01-01 -5'), (7, ' 0'),
    // (8, '2023-12-31 ').
    refused(
      "select k, concat(d, ' ', n) as c from t order by k",
      "concat of Date is not supported",
      tables,
    )
  }

  "`CONCAT` with no arguments" should "be refused by name, as DuckDB does" in {
    refused("select k, concat() as c from t order by k", "that function is not supported", tables)
  }

  "a concatenation in WHERE" should "still error, pending DuckDB parity" in {
    // DuckDB returns (1, 'ab-1') and (5, 'ab-1'). Scarlet throws
    // IllegalArgumentException: ab-1 is not a date, instead of comparing the joined text.
    intercept[IllegalArgumentException] {
      Sql.run(
        "select k, s || '-' || n from t where s || '-' || n = 'ab-1' order by k",
        tables,
      ) match
        case QueryResult.Rows(result) => val _ = result.collect()
        case _ => fail("expected rows")
    }
  }

  "GROUP BY over a concatenation" should "be refused by name" in {
    // DuckDB returns ('-22', 1), ('ab-1', 2), ('longer--5', 1), (NULL, 4).
    refused(
      "select s || '-' || n as c, count(*) as c2 from t group by s || '-' || n order by c",
      "that SQL syntax is not supported",
      tables,
    )
  }
