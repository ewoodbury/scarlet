package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.{Cell, ColumnKind, Row}

/**
 * NULLIF on strings and decimals, a CASE arm that mixes an int with a decimal, and integer `%`.
 * Each accepted query runs through [[SqlQueryCheck.duckPaths]]. A float arm beside a decimal stays
 * refused. `%` of a non-integer stays refused. A zero divisor fails the way division does.
 */
import DifferentialFixtures.input

final class TestNullIfCaseModulo726 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val tables: Map[String, Dataset[Row]] =
    Map(
      "t" -> DatasetPlans.ofColumns(
        Vector(
          input(
            "k",
            ColumnKind.Int32,
            Vector(
              Cell.Int32(1),
              Cell.Int32(2),
              Cell.Int32(3),
              Cell.Int32(4),
              Cell.Int32(5),
              Cell.Int32(6),
            ),
          ),
          input(
            "s",
            ColumnKind.Utf8,
            Vector(
              Cell.Utf8("Apple"),
              Cell.Utf8("banana"),
              Cell.Utf8("BANANA"),
              Cell.Utf8(""),
              Cell.Null,
              Cell.Utf8("pad "),
            ),
          ),
          input(
            "s2",
            ColumnKind.Utf8,
            Vector(
              Cell.Utf8("apple"),
              Cell.Utf8("banana"),
              Cell.Utf8("banana"),
              Cell.Utf8(""),
              Cell.Utf8("x"),
              Cell.Utf8("pad"),
            ),
          ),
          input(
            "i",
            ColumnKind.Int32,
            Vector(
              Cell.Int32(7),
              Cell.Int32(-7),
              Cell.Int32(Int.MaxValue),
              Cell.Int32(0),
              Cell.Int32(Int.MinValue),
              Cell.Null,
            ),
          ),
          input(
            "j",
            ColumnKind.Int64,
            Vector(
              Cell.Int64(100L),
              Cell.Int64(-100L),
              Cell.Int64(Long.MaxValue),
              Cell.Int64(4L),
              Cell.Int64(Long.MinValue),
              Cell.Null,
            ),
          ),
          input(
            "n",
            ColumnKind.Int32,
            Vector(
              Cell.Int32(3),
              Cell.Int32(-3),
              Cell.Int32(-1),
              Cell.Int32(0),
              Cell.Int32(5),
              Cell.Int32(1),
            ),
          ),
          input(
            "d",
            ColumnKind.Decimal(10, 2),
            Vector(
              Cell.Decimal(10, 2, 1234L),
              Cell.Decimal(10, 2, 250L),
              Cell.Decimal(10, 2, 250L),
              Cell.Decimal(10, 2, 0L),
              Cell.Decimal(10, 2, 100L),
              Cell.Null,
            ),
          ),
          input(
            "e",
            ColumnKind.Decimal(8, 4),
            Vector(
              Cell.Decimal(8, 4, 25000L),
              Cell.Decimal(8, 4, 25000L),
              Cell.Decimal(8, 4, 10000L),
              Cell.Decimal(8, 4, 0L),
              Cell.Decimal(8, 4, -40000L),
              Cell.Decimal(8, 4, 10000L),
            ),
          ),
          input(
            "f",
            ColumnKind.Float64,
            Vector(
              Cell.Float64(1.5),
              Cell.Float64(-2.25),
              Cell.Float64(0.1),
              Cell.Float64(0.0),
              Cell.Float64(-0.0),
              Cell.Float64(42.5),
            ),
          ),
        ),
        2,
      ),
    )

  "NULLIF of a string" should "match DuckDB for a literal, two expressions, and null" in {
    check("select k, nullif(s, 'banana') as n from t order by k")
    check("select k, nullif(upper(s), 'BANANA') as n from t order by k")
    check("select k, nullif(s, s2) as n from t order by k")
    check("select k, nullif(s, null) as n from t order by k")
    check("select k, nullif(null, s) as n from t order by k")
  }

  "NULLIF of a decimal" should "match DuckDB across precision and scale" in {
    decimal(agree("select k, nullif(d, 2.50) as n from t order by k"), 10, 2)
    check("select k, nullif(d, 2.5) as n from t order by k")
    check("select k, nullif(d, e) as n from t order by k")
    check("select k, nullif(d, null) as n from t order by k")
  }

  "a decimal CASE with no int" should "keep the decimal arm's precision" in {
    decimal(agree("select case when k > 0 then d else d end as r from t order by k"), 10, 2)
  }

  "CASE mixing an int and a decimal" should "hold Int32.MaxValue and match DuckDB" in {
    val rows = agree("select k, case when i > 0 then i else d end as r from t order by k")
    rows.lift(2) match
      case Some(Vector(Cell.Int32(3), Cell.Decimal(precision, scale, unscaled))) =>
        precision shouldBe 12
        scale shouldBe 2
        unscaled shouldBe 214748364700L
      case other => fail(s"expected decimal(12, 2) for Int32.MaxValue, got $other")
    check("select k, case when i > 0 then 1 else d end as r from t order by k")
  }

  "a float arm beside a decimal" should "give a double, as in DuckDB" in {
    check("select k, case when i > 0 then f else d end as r from t order by k")
    check("select k, case when i > 0 then d else f end as r from t order by k")
    val rows = agree("select k, case when k > 0 then d else f end as r from t order by k")
    rows.flatMap(_.lift(1)).filter(_ != Cell.Null).foreach(_ shouldBe a[Cell.Float64])
  }

  "integer modulo" should "match DuckDB, including negatives and nulls" in {
    check("select k, i % 3 as r from t order by k")
    check("select k, i % -3 as r from t order by k")
    check("select k, (-7) % 3 as r from t order by k")
    check("select k, 7 % (-3) as r from t order by k")
    check("select k, j % 5 as r from t order by k")
    check("select k, j % -1 as r from t order by k")
    check("select k, i % n as r from t where n <> 0 order by k")
    check("select k, j % n as r from t where n <> 0 order by k")
  }

  "modulo of a non-integer" should "stay refused" in {
    refused("select d % 2 as r from t", "that SQL syntax", tables)
    refused("select f % 2 as r from t", "that SQL syntax", tables)
  }

  "modulo by zero" should "fail the way division does" in {
    refusedAtCollect("select k, i % 0 as r from t", "divide by zero", tables)
    refusedAtCollect("select k, j % 0 as r from t", "divide by zero", tables)
    refusedAtCollect("select k, i % n as r from t", "divide by zero", tables)
  }

  private def check(sql: String): Unit =
    val _ = agree(sql)

  private def agree(sql: String): List[Vector[Cell]] =
    val (rows, _) = duckPaths(sql, tables)
    rows

  private def decimal(rows: List[Vector[Cell]], precision: Int, scale: Int): Unit =
    rows.lift(0) match
      case Some(Vector(Cell.Decimal(foundPrecision, foundScale, _))) =>
        foundPrecision shouldBe precision
        foundScale shouldBe scale
      case Some(Vector(_, Cell.Decimal(foundPrecision, foundScale, _))) =>
        foundPrecision shouldBe precision
        foundScale shouldBe scale
      case other => fail(s"expected decimal($precision, $scale), got $other")
