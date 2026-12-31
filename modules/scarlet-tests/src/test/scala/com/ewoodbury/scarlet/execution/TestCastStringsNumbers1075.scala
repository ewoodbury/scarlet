package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 1075: `CAST` / `TRY_CAST` between VARCHAR, INTEGER, BIGINT, DOUBLE, DATE and BOOLEAN,
 * with whitespace, signs, exponents, invalid text and NULL, inside filters and GROUP BY. Every
 * agreeing query runs through [[SqlQueryCheck.duckPaths]]: optimize on and off, the row path, and
 * the DuckDB oracle.
 *
 * Column rounding to a whole number now rounds ties to even, as DuckDB does for a column
 * (`WideTryCastSources`); a numeric literal rounds half away from zero, as DuckDB does there.
 * Shapes pinned as named refusals (`CAST is not supported`): anything to BOOLEAN, DOUBLE to
 * INTEGER/VARCHAR, and CAST inside GROUP BY. One shape is pinned pending: a date-only literal cast
 * to TIMESTAMP, which Scarlet returns as int64 seconds where DuckDB returns a timestamp. DuckDB
 * expected rows for both are recorded in the assignment's `## Results`.
 */
final class TestCastStringsNumbers1075 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def input(name: String, kind: ColumnKind, cells: Vector[Cell]): WideInput =
    WideInput.ofCells(ColumnField(name, kind), cells)

  private val tables: Map[String, Dataset[Row]] = Map(
    "t" -> DatasetPlans.ofColumns(
      Vector(
        input(
          "k",
          ColumnKind.Int32,
          Vector(1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14).map(Cell.Int32.apply),
        ),
        input(
          "s",
          ColumnKind.Utf8,
          Vector(
            Cell.Utf8("42"),
            Cell.Utf8("-7"),
            Cell.Utf8(" 42 "),
            Cell.Utf8("+9"),
            Cell.Utf8("1.5"),
            Cell.Utf8("1e3"),
            Cell.Utf8("2024-02-29"),
            Cell.Utf8("1969-12-31"),
            Cell.Utf8("true"),
            Cell.Utf8("FALSE"),
            Cell.Utf8("yes"),
            Cell.Null,
            Cell.Utf8("abc"),
            Cell.Utf8("9999999999"),
          ),
        ),
        input(
          "n",
          ColumnKind.Int32,
          Vector(
            Cell.Int32(42),
            Cell.Int32(-7),
            Cell.Int32(0),
            Cell.Int32(100),
            Cell.Int32(42),
            Cell.Null,
            Cell.Int32(7),
            Cell.Int32(-1),
            Cell.Int32(0),
            Cell.Int32(99),
            Cell.Int32(42),
            Cell.Null,
            Cell.Int32(5),
            Cell.Int32(10),
          ),
        ),
        input(
          "d",
          ColumnKind.Float64,
          Vector(
            Cell.Float64(1.5),
            Cell.Float64(-2.5),
            Cell.Float64(0.0),
            Cell.Float64(100.25),
            Cell.Float64(1.5),
            Cell.Null,
            Cell.Float64(3.0),
            Cell.Float64(-0.5),
            Cell.Float64(0.0),
            Cell.Float64(99.9),
            Cell.Float64(1.5),
            Cell.Null,
            Cell.Float64(5.0),
            Cell.Float64(10.0),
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
        input("d", ColumnKind.Float64, Vector.empty),
      ),
      1,
    ),
  )

  private def agree(sql: String): Unit =
    val (scarlet, _) = duckPaths(sql, tables)
    val _ = scarlet

  private def refused(sql: String): Unit =
    refused(sql, "CAST is not supported", tables)

  /**
   * Both engines reject the cast: Scarlet with `IllegalArgumentException`, DuckDB with
   * `SQLException`.
   */
  private def bothError(sql: String): Unit =
    val thrown = intercept[IllegalArgumentException] {
      Sql.run(sql, tables) match
        case QueryResult.Rows(result) => val _ = result.collect()
        case _ => fail("expected rows")
    }
    val _ = thrown
    intercept[java.sql.SQLException] {
      val _ = DuckConformance.query(sql, tables)
    }

  "TRY_CAST of text to INTEGER" should "parse, trim, take signs, and null on bad text" in {
    agree("select k, try_cast(s as integer) as v from t order by k")
  }

  "TRY_CAST of text to BIGINT" should "widen past the integer range" in {
    agree("select k, try_cast(s as bigint) as v from t order by k")
  }

  "TRY_CAST of text to DOUBLE" should "take fractions and exponents" in {
    agree("select k, try_cast(s as double) as v from t order by k")
  }

  "TRY_CAST of text to DATE over a column" should "keep the day count on every path" in {
    // The DuckDB oracle reports DATE results as Int32 day counts while Scarlet returns
    // Cell.Date, so this shape is checked across Scarlet's own paths only.
    val (scarlet, _) = samePaths("select k, try_cast(s as date) as v from t order by k", tables)
    scarlet shouldBe List(
      Vector(Cell.Int32(1), Cell.Null),
      Vector(Cell.Int32(2), Cell.Null),
      Vector(Cell.Int32(3), Cell.Null),
      Vector(Cell.Int32(4), Cell.Null),
      Vector(Cell.Int32(5), Cell.Null),
      Vector(Cell.Int32(6), Cell.Null),
      Vector(Cell.Int32(7), Cell.Date(19782)),
      Vector(Cell.Int32(8), Cell.Date(-1)),
      Vector(Cell.Int32(9), Cell.Null),
      Vector(Cell.Int32(10), Cell.Null),
      Vector(Cell.Int32(11), Cell.Null),
      Vector(Cell.Int32(12), Cell.Null),
      Vector(Cell.Int32(13), Cell.Null),
      Vector(Cell.Int32(14), Cell.Null),
    )
  }

  "TRY_CAST of a DOUBLE to INTEGER" should "round ties to even" in {
    agree("select k, try_cast(d as integer) as v from t order by k")
    agree("select k, try_cast(d as bigint) as v from t order by k")
    agree("select k, try_cast(-2.5 as integer) as v from t order by k limit 1")
    agree("select k, try_cast(2.5 as integer) as v from t order by k limit 1")
    agree("select k, try_cast(1.5 as integer) as v from t order by k limit 1")
  }

  "CAST of an integer" should "widen and stringify" in {
    agree("select k, cast(n as bigint) as v from t order by k")
    agree("select k, cast(n as double) as v from t order by k")
    agree("select k, cast(n as varchar) as v from t order by k")
  }

  "CAST of a DOUBLE" should "widen to DOUBLE" in {
    agree("select k, cast(d as double) as v from t order by k")
  }

  "CAST of literals" should "trim, take signs, exponents, and the leap day" in {
    agree("select k, cast(' 42 ' as integer) as v from t order by k limit 1")
    agree("select k, cast('1e3' as double) as v from t order by k limit 1")
    agree("select k, cast('-0' as integer) as v from t order by k limit 1")
    agree("select k, cast('2024-02-29' as date) as v from t order by k limit 1")
    agree("select k, cast('9999999999' as bigint) as v from t order by k limit 1")
    agree("select k, cast('42' as double) as v from t order by k limit 1")
    agree("select k, cast(42 as varchar) as v from t order by k limit 1")
    agree("select k, cast(1.5 as varchar) as v from t order by k limit 1")
    agree("select k, try_cast('2023-02-29' as date) as v from t order by k limit 1")
    agree("select k, try_cast('  ' as integer) as v from t order by k limit 1")
    agree("select k, try_cast('abc' as integer) as v from t order by k limit 1")
    agree("select k, try_cast('2024-02-29 10:30:00' as timestamp) as v from t order by k limit 1")
    agree("select k, cast(null as integer) as v from t order by k limit 1")
  }

  "CAST in a filter" should "keep the matching rows" in {
    agree("select k from t where try_cast(s as integer) > 10 order by k")
    agree("select k from t where cast('42' as integer) > 10 order by k limit 1")
    agree("select k, try_cast(s as integer) as v from t where k > 12 order by k")
  }

  "CAST over an empty input" should "return no rows" in {
    agree("select k, try_cast(s as integer) as v from empty order by k")
    agree("select k, cast(n as varchar) as v from empty order by k")
  }

  "CAST of bad text" should "fail in both engines" in {
    bothError("select k, cast(s as integer) as v from t order by k")
    bothError("select k, cast('2023-02-29' as date) as v from t order by k limit 1")
    bothError("select k, cast('9999999999' as integer) as v from t order by k limit 1")
  }

  "CAST to BOOLEAN" should "be refused by name" in {
    refused("select k, cast(s as boolean) as v from t order by k")
    refused("select k, try_cast(s as boolean) as v from t order by k")
    refused("select k, cast('true' as boolean) as v from t order by k limit 1")
    refused("select k, cast(n as boolean) as v from t order by k")
    refused("select k, try_cast(n as boolean) as v from t order by k")
  }

  "CAST of a DOUBLE to INTEGER or VARCHAR" should "be refused by name" in {
    refused("select k, cast(d as integer) as v from t order by k")
    refused("select k, cast(d as varchar) as v from t order by k")
    refused("select k, cast(n as date) as v from t order by k")
  }

  "CAST in GROUP BY" should "be refused by name" in {
    refused("select cast(s as integer) as v, count(*) as c from t group by 1 order by 1")
    refused("select try_cast(s as integer) as v, count(*) as c from t group by 1 order by 1")
  }

  "CAST of a date-only literal to TIMESTAMP" should "keep Scarlet's seconds form, pending DuckDB parity" in {
    // DuckDB returns Timestamp(1709164800000000); Scarlet returns the int64 second count.
    val (scarlet, _) = samePaths(
      "select k, cast('2024-02-29' as timestamp) as v from t order by k limit 1",
      tables,
    )
    scarlet shouldBe List(Vector(Cell.Int32(1), Cell.Int64(1709164800L)))
  }
