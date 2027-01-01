package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * SQL CAST of a column or expression reuses ColumnExpr.Cast. Results match optimize off, the row
 * path, and a small DuckDB oracle. CAST to an unsized varchar runs for int, long, bool, and
 * string, and decimal; float, a sized varchar, or a conversion that would disagree with DuckDB
 * names the node.
 */
@SuppressWarnings(Array("org.wartremover.warts.Equals", "org.wartremover.warts.IsInstanceOf"))
class TestSqlCast extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  "cast to bigint" should "widen an int column and keep a null" in {
    val sql = "select k, q, cast(q as bigint) as wide from nums order by k"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int64(10)),
      Vector(Cell.Int32(2), Cell.Null, Cell.Null),
      Vector(Cell.Int32(3), Cell.Int32(4), Cell.Int64(4)),
    )
    agreePaths(sql, expected, nums) should include("WideCompute")
  }

  "a postgres-style cast" should "widen the same way" in {
    val sql = "select k, q::bigint as wide from nums order by k"
    agreePaths(
      sql,
      List(
        Vector(Cell.Int32(1), Cell.Int64(10)),
        Vector(Cell.Int32(2), Cell.Null),
        Vector(Cell.Int32(3), Cell.Int64(4)),
      ),
      nums,
    ) should include("WideCompute")
  }

  "cast to double" should "turn an int into a float64" in {
    val sql = "select k, cast(k as double) as d from nums order by k"
    agreePaths(
      sql,
      List(
        Vector(Cell.Int32(1), Cell.Float64(1.0)),
        Vector(Cell.Int32(2), Cell.Float64(2.0)),
        Vector(Cell.Int32(3), Cell.Float64(3.0)),
      ),
      nums,
    ) should include("WideCompute")
  }

  "cast to decimal" should "scale an int onto decimal(10, 2)" in {
    val sql = "select k, cast(k as decimal(10, 2)) as price from nums order by k"
    agreePaths(
      sql,
      List(
        Vector(Cell.Int32(1), Cell.Decimal(10, 2, 100L)),
        Vector(Cell.Int32(2), Cell.Decimal(10, 2, 200L)),
        Vector(Cell.Int32(3), Cell.Decimal(10, 2, 300L)),
      ),
      nums,
    ) should include("WideCompute")
  }

  "cast of a decimal" should "lower onto double" in {
    val sql = "select k, price, cast(price as double) as d from prices order by k"
    agreePaths(
      sql,
      List(
        Vector(Cell.Int32(1), Cell.Decimal(12, 2, 150L), Cell.Float64(1.5)),
        Vector(Cell.Int32(2), Cell.Decimal(12, 2, 250L), Cell.Float64(2.5)),
        Vector(Cell.Int32(3), Cell.Decimal(12, 2, 200L), Cell.Float64(2.0)),
      ),
      prices,
    ) should include("WideCompute")
  }

  "a date literal cast" should "be a date" in {
    val sql = "select k, cast('2020-01-02' as date) as day from nums order by k"
    val (columnar, _) = samePaths(sql, nums)
    val days = columnar.flatMap(_.lift(1)).distinct
    days.size shouldBe 1
    days.headOption match
      case Some(_: Cell.Date) => succeed
      case other => fail(s"expected a date, got $other")
  }

  "cast to varchar" should "print an int and keep a null" in {
    val sql = "select k, cast(q as varchar) as t, cast(k as text) as u from nums order by k"
    agreePaths(
      sql,
      List(
        Vector(Cell.Int32(1), Cell.Utf8("10"), Cell.Utf8("1")),
        Vector(Cell.Int32(2), Cell.Null, Cell.Utf8("2")),
        Vector(Cell.Int32(3), Cell.Utf8("4"), Cell.Utf8("3")),
      ),
      nums,
    ) should include("WideCompute")
  }

  it should "print a negative bigint, a bool, and keep a string" in {
    val sql =
      "select k, cast(n as varchar) as a, cast(b as varchar) as c, cast(w as varchar) as d " +
        "from mixed order by k"
    val _ = agreePaths(
      sql,
      List(
        Vector(Cell.Int32(1), Cell.Utf8("-1"), Cell.Utf8("true"), Cell.Utf8("hi")),
        Vector(Cell.Int32(2), Cell.Utf8("9000000000"), Cell.Utf8("false"), Cell.Utf8("")),
      ),
      mixed,
    )
  }

  it should "bind a null and a string literal" in {
    val sql =
      "select k, cast(null as varchar) as n, cast('hello' as varchar) as h, 7::varchar as s " +
        "from nums order by k"
    val (columnar, _) = duckPaths(sql, nums, rowPath = false)
    columnar shouldBe List(1, 2, 3).map(k =>
      Vector(Cell.Int32(k), Cell.Null, Cell.Utf8("hello"), Cell.Utf8("7")),
    )
  }

  it should "name the node for a float or a sized varchar" in {
    List(
      "select cast(cast(k as double) as varchar) from nums" -> nums,
      "select cast(k as varchar(3)) from nums" -> nums,
    ).foreach { (sql, input) =>
      refused(sql, "CAST", input)
    }
  }

  "cast of a decimal to an integer" should "round half away from zero" in {
    agreePaths(
      "select k, cast(price as int) as v from prices order by k",
      List(
        Vector(Cell.Int32(1), Cell.Int32(2)),
        Vector(Cell.Int32(2), Cell.Int32(3)),
        Vector(Cell.Int32(3), Cell.Int32(2)),
      ),
      prices,
    ) should include("WideCompute")
    agreePaths(
      "select k, cast(price as bigint) as v from prices order by k",
      List(
        Vector(Cell.Int32(1), Cell.Int64(2L)),
        Vector(Cell.Int32(2), Cell.Int64(3L)),
        Vector(Cell.Int32(3), Cell.Int64(2L)),
      ),
      prices,
    ) should include("WideCompute")
  }

  private def mixed: Map[String, Dataset[Row]] =
    Map(
      "mixed" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2)),
          WideInput.longs("n", Array(-1L, 9000000000L)),
          WideInput.bools("b", Array(true, false)),
          WideInput.strings("w", Array("hi", "")),
        ),
        1,
      ),
    )

  private def prices: Map[String, Dataset[Row]] =
    Map(
      "prices" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2, 3)),
          WideInput.decimals("price", 12, 2, Array(150L, 250L, 200L)),
        ),
        1,
      ),
    )
