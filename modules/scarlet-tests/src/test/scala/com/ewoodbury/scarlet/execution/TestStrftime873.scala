package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{DateRule, WideInput}

/**
 * `STRFTIME(d, fmt)` with a literal format: `%Y %m %d %H %M %S %j %%`, zero-padded, other
 * specifiers refused. Dates give `00:00:00` for the clock parts. Function forms run through
 * [[SqlQueryCheck.duckPaths]] (and `samePaths` for the epoch column, as in the date-part tests):
 * optimize on and off, the row path, and the DuckDB oracle. Null dates stay null.
 */
class TestStrftime873 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  "strftime of a date literal" should "match DuckDB" in {
    val sql =
      "select k, strftime(date '2024-01-07', '%Y-%m-%d %H:%M:%S %j %%') as f from w order by k"
    val (columnar, _) = duckPaths(sql, tables)
    val _ = columnar
  }

  "strftime of a timestamp literal" should "match DuckDB" in {
    val sql =
      "select k, strftime(timestamp '2024-02-29 06:07:08', '%Y-%m-%d %H:%M:%S %j') as f from w order by k"
    val (columnar, _) = duckPaths(sql, tables)
    val _ = columnar
  }

  "strftime with literal text and a percent" should "match DuckDB" in {
    val sql =
      "select k, strftime(date '0999-05-06', 'Day %j of %Y %%') as f from w order by k"
    val (columnar, _) = duckPaths(sql, tables)
    val _ = columnar
  }

  "strftime of a date column" should "keep a null and match DuckDB" in {
    val sql =
      "select k, strftime(d, '%Y-%m-%d %H:%M:%S %j') as f from w order by k"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Utf8("2024-01-07 00:00:00 007")),
      Vector(Cell.Int32(2), Cell.Null),
      Vector(Cell.Int32(3), Cell.Utf8("1995-09-17 00:00:00 260")),
    )
    val (columnar, shape) = duckPaths(sql, tables, dates = Set("d"))
    columnar shouldBe expected
    shape should include("WideCompute")
  }

  "strftime of a timestamp column" should "keep a null" in {
    val sql =
      "select k, strftime(ts, '%Y-%m-%d %H:%M:%S %j') as f from w order by k"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Utf8("2024-02-29 06:07:08 060")),
      Vector(Cell.Int32(2), Cell.Null),
      Vector(Cell.Int32(3), Cell.Utf8("2024-12-31 00:00:00 366")),
    )
    val (columnar, shape) = samePaths(sql, tables)
    columnar shouldBe expected
    shape should include("WideCompute")
  }

  "strftime with a constant format" should "keep a null and match DuckDB" in {
    for format <- List("constant", "%%", "a%%b") do
      val (columnar, _) =
        duckPaths(
          s"select k, strftime(d, '$format') as f from w order by k",
          tables,
          dates = Set("d"),
        )
      val _ = columnar
  }

  "an unsupported specifier or an empty or trailing format" should "be refused" in {
    refused(
      "select strftime(date '2024-01-07', '%Q') from w",
      "is not supported",
      tables,
    )
    refused("select strftime(date '2024-01-07', '%') from w", "is not supported", tables)
    refused("select strftime(date '2024-01-07', '') from w", "is not supported", tables)
  }

  "a non-literal format, a text date, or a wrong argument count" should "be refused" in {
    refused("select strftime(d, k) from w", "is not supported", tables)
    refused("select strftime(s, '%Y') from w", "strftime of Utf8 is not supported", tables)
    refused("select strftime(d) from w", "is not supported", tables)
    refused("select strftime(d, '%Y', '%m') from w", "is not supported", tables)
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
            Array(epoch("2024-02-29 06:07:08"), 0L, epoch("2024-12-31 00:00:00")),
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
