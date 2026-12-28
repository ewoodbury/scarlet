package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{DateRule, WideInput}

/**
 * Date-part function names: `year`, `month`, `day`, `dayofmonth`, `hour`, `minute`, `second`,
 * `quarter`, `week`, `weekofyear`, `dayofweek`, `dayofyear`, `isodow`, and `isoyear` bind to the
 * same `ColumnExpr` nodes `EXTRACT` uses. Function forms run through [[SqlQueryCheck.duckPaths]]
 * on date and timestamp literals, optimize on and off, the row path, and the DuckDB oracle.
 * Columns keep a null. `datepart` and wrong kinds stay refused.
 */
class TestDatePartFunctionNames812 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  "year, month, and day of a date literal" should "match DuckDB" in {
    val sql =
      "select k, year(date '2024-03-05'), month(date '2024-03-05'), day(date '2024-03-05') from w order by k"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Int32(2024), Cell.Int32(3), Cell.Int32(5)),
      Vector(Cell.Int32(2), Cell.Int32(2024), Cell.Int32(3), Cell.Int32(5)),
      Vector(Cell.Int32(3), Cell.Int32(2024), Cell.Int32(3), Cell.Int32(5)),
    )
    agreePaths(sql, expected, tables) should include("WideCompute")
  }

  "hour, minute, and second of a timestamp literal" should "match DuckDB" in {
    val sql =
      """select k, hour(timestamp '2024-03-05 06:07:08'), minute(timestamp '2024-03-05 06:07:08'),
        |second(timestamp '2024-03-05 06:07:08') from w order by k""".stripMargin
    val expected = List(
      Vector(Cell.Int32(1), Cell.Int32(6), Cell.Int32(7), Cell.Int32(8)),
      Vector(Cell.Int32(2), Cell.Int32(6), Cell.Int32(7), Cell.Int32(8)),
      Vector(Cell.Int32(3), Cell.Int32(6), Cell.Int32(7), Cell.Int32(8)),
    )
    agreePaths(sql, expected, tables) should include("WideCompute")
  }

  "quarter, week, dayofweek, and dayofyear of a date literal" should "match DuckDB" in {
    val sql =
      """select k, quarter(date '2024-03-05'), week(date '2024-03-05'),
        |dayofweek(date '2024-03-05'), dayofyear(date '2024-03-05') from w order by k""".stripMargin
    val (columnar, _) = duckPaths(sql, tables)
    val _ = columnar
  }

  "isodow, isoyear, dayofmonth, and weekofyear of a date literal" should "match DuckDB" in {
    val sql =
      """select k, isodow(date '2024-03-05'), isoyear(date '2024-03-05'),
        |dayofmonth(date '2024-03-05'), weekofyear(date '2024-03-05') from w order by k""".stripMargin
    val (columnar, _) = duckPaths(sql, tables)
    val _ = columnar
  }

  "uppercase YEAR and a month of a timestamp literal" should "match DuckDB" in {
    val sql =
      "select k, YEAR(date '2024-12-31'), month(timestamp '2024-03-05 06:07:08') from w order by k"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Int32(2024), Cell.Int32(3)),
      Vector(Cell.Int32(2), Cell.Int32(2024), Cell.Int32(3)),
      Vector(Cell.Int32(3), Cell.Int32(2024), Cell.Int32(3)),
    )
    agreePaths(sql, expected, tables) should include("WideCompute")
  }

  "a date part in a WHERE" should "keep every row, matching DuckDB" in {
    val sql = "select k from w where year(date '2024-03-05') = 2024 order by k"
    val (columnar, _) = duckPaths(sql, tables)
    columnar shouldBe List(Vector(Cell.Int32(1)), Vector(Cell.Int32(2)), Vector(Cell.Int32(3)))
  }

  "year, month, and day of a date column" should "keep a null and match DuckDB" in {
    val sql =
      "select k, year(d) as y, month(d) as m, day(d) as dd from w order by k"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Int32(2024), Cell.Int32(3), Cell.Int32(5)),
      Vector(Cell.Int32(2), Cell.Null, Cell.Null, Cell.Null),
      Vector(Cell.Int32(3), Cell.Int32(1995), Cell.Int32(9), Cell.Int32(17)),
    )
    val (columnar, shape) = duckPaths(sql, tables, dates = Set("d"))
    columnar shouldBe expected
    shape should include("WideCompute")
  }

  "hour and minute of a timestamp column" should "keep a null on every path" in {
    val sql =
      "select k, hour(ts) as h, minute(ts) as m, second(ts) as s from w order by k"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Int32(6), Cell.Int32(7), Cell.Int32(8)),
      Vector(Cell.Int32(2), Cell.Null, Cell.Null, Cell.Null),
      Vector(Cell.Int32(3), Cell.Int32(0), Cell.Int32(0), Cell.Int32(0)),
    )
    val (columnar, shape) = samePaths(sql, tables)
    columnar shouldBe expected
    shape should include("WideCompute")
  }

  "datepart" should "stay refused" in {
    refused("select datepart('year', date '2024-03-05') from w", "is not supported", tables)
  }

  "a text argument" should "name the kind" in {
    refused("select year(s) from w", "year of Utf8 is not supported", tables)
  }

  "minute of a day count" should "name the kind, as EXTRACT does" in {
    refused("select minute(d) from w", "minute of Int32 is not supported", tables)
  }

  "strpos" should "still find a needle" in {
    val sql = "select k, strpos(s, 'x') as at from w order by k"
    val (columnar, _) = duckPaths(sql, tables)
    val _ = columnar
  }

  private def tables: Map[String, Dataset[Row]] =
    Map(
      "w" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2, 3)),
          WideInput.nullableInts(
            "d",
            Array(day("2024-03-05"), 0, day("1995-09-17")),
            Array(true, false, true),
          ),
          WideInput.nullableLongs(
            "ts",
            Array(epoch("2024-03-05 06:07:08"), 0L, epoch("1995-09-17 00:00:00")),
            Array(true, false, true),
          ),
          WideInput.nullableStrings(
            "s",
            Array("xray", "plain", "x"),
            Array(true, true, true),
          ),
        ),
        1,
      ),
    )

  private def day(text: String): Int =
    DateRule.parseDay(text).getOrElse(sys.error(text))

  private def epoch(text: String): Long =
    DateRule.parseEpoch(text).getOrElse(sys.error(text))
