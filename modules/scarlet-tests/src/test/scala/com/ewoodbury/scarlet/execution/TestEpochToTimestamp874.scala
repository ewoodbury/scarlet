package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{DateRule, WideInput}

/**
 * `EPOCH`, `EPOCH_MS`, and `TO_TIMESTAMP`, matching DuckDB. `EPOCH` is a double of seconds and
 * `EPOCH_MS` a long of milliseconds, both from day counts, epoch seconds, dates, and timestamps,
 * with fractions kept and milliseconds rounded to the nearest, half away from zero. `TO_TIMESTAMP`
 * takes seconds as an int, long, or float. Nulls stay null. Function forms run through
 * [[SqlQueryCheck.duckPaths]] (all paths plus the DuckDB oracle) against literals and columns.
 */
class TestEpochToTimestamp874 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  "epoch of a date literal" should "match DuckDB" in {
    val sql = "select k, epoch(date '2024-01-07') as f from w order by k"
    val (columnar, _) = duckPaths(sql, tables)
    val _ = columnar
  }

  "epoch of a timestamp literal with a fraction" should "match DuckDB" in {
    val sql =
      "select k, epoch(timestamp '2024-02-29 06:07:08.123456') as f from w order by k"
    val (columnar, _) = duckPaths(sql, tables)
    val _ = columnar
  }

  "epoch of a date column" should "keep a null and match DuckDB" in {
    val sql = "select k, epoch(d) as f from w order by k"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Float64(1704585600.0)),
      Vector(Cell.Int32(2), Cell.Null),
      Vector(Cell.Int32(3), Cell.Float64(-86400.0)),
    )
    val (columnar, shape) = duckPaths(sql, tables, dates = Set("d"))
    columnar shouldBe expected
    shape should include("WideCompute")
  }

  "epoch of a timestamp column" should "keep a fraction, a negative fraction, and a null" in {
    val sql = "select k, epoch(ts) as f from w order by k"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Float64(1709186828.123456)),
      Vector(Cell.Int32(2), Cell.Null),
      Vector(Cell.Int32(3), Cell.Float64(-0.000001)),
    )
    val (columnar, shape) = duckPaths(sql, tables)
    columnar shouldBe expected
    shape should include("WideCompute")
  }

  "epoch_ms of a timestamp literal" should "match DuckDB" in {
    val sql =
      "select k, epoch_ms(timestamp '2024-02-29 06:07:08.123456') as f from w order by k"
    val (columnar, _) = duckPaths(sql, tables)
    val _ = columnar
  }

  "epoch_ms of a date and a timestamp column" should "round to the nearest millisecond and keep a null" in {
    val sql = "select k, epoch_ms(d), epoch_ms(ts) from w order by k"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Int64(1704585600000L), Cell.Int64(1709186828123L)),
      Vector(Cell.Int32(2), Cell.Null, Cell.Null),
      Vector(Cell.Int32(3), Cell.Int64(-86400000L), Cell.Int64(0L)),
    )
    val (columnar, shape) = duckPaths(sql, tables, dates = Set("d"))
    columnar shouldBe expected
    shape should include("WideCompute")
  }

  "epoch_ms of a timestamp literal" should "round half away from zero on both sides of the epoch" in {
    val sql =
      "select k, epoch_ms(timestamp '2024-02-29 06:07:08.123499'), " +
        "epoch_ms(timestamp '2024-02-29 06:07:08.123500'), " +
        "epoch_ms(timestamp '2024-02-29 06:07:08.123501'), " +
        "epoch_ms(timestamp '1969-12-31 23:59:59.999499'), " +
        "epoch_ms(timestamp '1969-12-31 23:59:59.999500'), " +
        "epoch_ms(timestamp '1969-12-31 23:59:59.999501') from w order by k"
    val (columnar, _) = duckPaths(sql, tables)
    val _ = columnar
  }

  "to_timestamp of a literal" should "keep a fraction, a negative fraction, and match DuckDB kinds" in {
    val sql =
      "select k, to_timestamp(1709167628), to_timestamp(1709167628.123456), to_timestamp(-1.5) from w order by k"
    val expected = List(
      Vector(
        Cell.Int32(1),
        Cell.Timestamp(1709167628000000L),
        Cell.Timestamp(1709167628123456L),
        Cell.Timestamp(-1500000L),
      ),
      Vector(
        Cell.Int32(2),
        Cell.Timestamp(1709167628000000L),
        Cell.Timestamp(1709167628123456L),
        Cell.Timestamp(-1500000L),
      ),
      Vector(
        Cell.Int32(3),
        Cell.Timestamp(1709167628000000L),
        Cell.Timestamp(1709167628123456L),
        Cell.Timestamp(-1500000L),
      ),
    )
    val (columnar, _) = samePaths(sql, tables)
    columnar shouldBe expected
  }

  "to_timestamp of an int and a double column" should "keep a null and match DuckDB kinds" in {
    val sql = "select k, to_timestamp(s), to_timestamp(f) from w order by k"
    val expected = List(
      Vector(
        Cell.Int32(1),
        Cell.Timestamp(1709167628000000L),
        Cell.Timestamp(1709167628123456L),
      ),
      Vector(Cell.Int32(2), Cell.Null, Cell.Null),
      Vector(Cell.Int32(3), Cell.Timestamp(-1000000L), Cell.Timestamp(-1500000L)),
    )
    val (columnar, shape) = samePaths(sql, tables)
    columnar shouldBe expected
    shape should include("WideCompute")
  }

  "epoch, epoch_ms, and to_timestamp of the null literal" should "be null" in {
    val sql = "select k, epoch(NULL), epoch_ms(NULL), to_timestamp(NULL) from w order by k"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Null, Cell.Null, Cell.Null),
      Vector(Cell.Int32(2), Cell.Null, Cell.Null, Cell.Null),
      Vector(Cell.Int32(3), Cell.Null, Cell.Null, Cell.Null),
    )
    val (columnar, _) = samePaths(sql, tables)
    columnar shouldBe expected
  }

  "epoch and epoch_ms of a float or a text" should "be refused" in {
    refused("select epoch(f) from w", "of Float64 is not supported", tables)
    refused("select epoch(t) from w", "of Utf8 is not supported", tables)
    refused("select epoch_ms(f) from w", "of Float64 is not supported", tables)
  }

  "to_timestamp of text or a wrong argument count" should "be refused" in {
    refused("select to_timestamp(t) from w", "of Utf8 is not supported", tables)
    refused("select epoch(d, d) from w", "is not supported", tables)
    refused("select epoch() from w", "is not supported", tables)
    refused("select to_timestamp(t, t) from w", "is not supported", tables)
  }

  private def tables: Map[String, Dataset[Row]] =
    Map(
      "w" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2, 3)),
          WideInput.nullableInts(
            "d",
            Array(day("2024-01-07"), 0, day("1969-12-31")),
            Array(true, false, true),
          ),
          WideInput.nullableTimestamps(
            "ts",
            Array(
              micros("2024-02-29 06:07:08.123456"),
              0L,
              micros("1969-12-31 23:59:59.999999"),
            ),
            Array(true, false, true),
          ),
          WideInput.nullableInts(
            "s",
            Array(1709167628, 0, -1),
            Array(true, false, true),
          ),
          WideInput.nullableDoubles(
            "f",
            Array(1709167628.123456, 0.0, -1.5),
            Array(true, false, true),
          ),
          WideInput.nullableStrings(
            "t",
            Array("xray", "plain", "x"),
            Array(true, true, true),
          ),
        ),
        1,
      ),
    )

  private def day(text: String): Int =
    DateRule.parseDay(text).getOrElse(sys.error(text))

  private def micros(text: String): Long =
    DateRule.parseMicros(text).getOrElse(sys.error(text))
