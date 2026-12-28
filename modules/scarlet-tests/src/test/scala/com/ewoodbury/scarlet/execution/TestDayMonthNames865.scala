package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{DateRule, WideInput}

/**
 * `DAYNAME` and `MONTHNAME` give the English weekday and month names of a date or timestamp, and
 * `DAYOFWEEK`, `DAYOFYEAR`, and `QUARTER` keep matching DuckDB. Names are a searched case over the
 * `dow` and `month` parts; nulls stay null and text arguments stay refused. Function forms run
 * through [[SqlQueryCheck.duckPaths]]: optimize on and off, the row path, and the DuckDB oracle.
 */
class TestDayMonthNames865 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  "dayname and monthname of date literals" should "match DuckDB" in {
    val sql =
      "select k, dayname(date '2024-01-07'), monthname(date '2024-01-07'), dayname(date '2024-12-31'), monthname(date '2024-12-31') from w order by k"
    val (columnar, _) = duckPaths(sql, tables)
    val _ = columnar
  }

  "dayname and monthname of timestamp literals" should "match DuckDB" in {
    val sql =
      "select k, dayname(timestamp '2024-02-29 12:00:00'), monthname(timestamp '2024-02-29 12:00:00'), dayname(timestamp '1995-09-17 00:00:00'), monthname(timestamp '1995-09-17 00:00:00') from w order by k"
    val (columnar, _) = duckPaths(sql, tables)
    val _ = columnar
  }

  "dayofweek, dayofyear, and quarter" should "match DuckDB on a date literal" in {
    val sql =
      "select k, dayofweek(date '2024-01-07'), dayofyear(date '2024-01-07'), quarter(date '2024-01-07'), dayofweek(timestamp '2024-02-29 12:00:00'), dayofyear(timestamp '2024-02-29 12:00:00'), quarter(timestamp '2024-02-29 12:00:00') from w order by k"
    val (columnar, _) = duckPaths(sql, tables)
    val _ = columnar
  }

  "dayname and monthname of a date column" should "keep a null and match DuckDB" in {
    val sql =
      "select k, dayname(d) as dn, monthname(d) as mn from w order by k"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Utf8("Sunday"), Cell.Utf8("January")),
      Vector(Cell.Int32(2), Cell.Null, Cell.Null),
      Vector(Cell.Int32(3), Cell.Utf8("Sunday"), Cell.Utf8("September")),
    )
    val (columnar, shape) = duckPaths(sql, tables, dates = Set("d"))
    columnar shouldBe expected
    shape should include("WideCompute")
  }

  "dayname and monthname of a timestamp column" should "keep a null and match DuckDB" in {
    val sql =
      "select k, dayname(ts) as dn, monthname(ts) as mn from w order by k"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Utf8("Thursday"), Cell.Utf8("February")),
      Vector(Cell.Int32(2), Cell.Null, Cell.Null),
      Vector(Cell.Int32(3), Cell.Utf8("Tuesday"), Cell.Utf8("December")),
    )
    val (columnar, shape) = samePaths(sql, tables)
    columnar shouldBe expected
    shape should include("WideCompute")
  }

  "uppercase DAYNAME and MONTHNAME" should "bind like the lowercase names" in {
    val sql =
      "select k, DAYNAME(date '2024-01-08'), MONTHNAME(date '2024-01-08') from w order by k"
    val (columnar, _) = duckPaths(sql, tables)
    val _ = columnar
  }

  "a text argument" should "name the kind" in {
    refused("select dayname(s) from w", "dayname of Utf8 is not supported", tables)
    refused("select monthname(s) from w", "monthname of Utf8 is not supported", tables)
  }

  "a wrong argument count" should "be refused" in {
    refused("select dayname() from w", "is not supported", tables)
    refused(
      "select dayname(date '2024-01-07', date '2024-01-08') from w",
      "is not supported",
      tables,
    )
  }

  private def tables: Map[String, Dataset[Row]] =
    Map(
      "w" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2, 3)),
          WideInput.nullableInts(
            "d",
            Array(day("2024-01-07"), 0, day("1995-09-17")),
            Array(true, false, true),
          ),
          WideInput.nullableLongs(
            "ts",
            Array(epoch("2024-02-29 12:00:00"), 0L, epoch("2024-12-31 00:00:00")),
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
