package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{DateRule, WideInput}

/**
 * DATE and TIMESTAMP columns compared with string literals, typed literals, and casts (assignment
 * 1384). Filter forms agree with DuckDB through [[SqlQueryCheck.duckPaths]]; a bare `CAST`
 * projection is refused ("that SQL syntax is not supported") while DuckDB answers `Int32(19723)` /
 * `Timestamp(1704110400000000)`. The `d`/`ts` projection uses [[SqlQueryCheck.samePaths]] because
 * `DuckConformance` reads DATE results back as Int32.
 */
final class TestDifferentialTemporalLiterals1384
    extends AnyFlatSpec
    with SqlBatch
    with SqlQueryCheck:

  "date columns compared with string, typed and cast literals" should "match DuckDB" in {
    val (string, _) = duckPaths("select k from t where d >= '2024-01-01' order by k", tables)
    val _ = string
    val (exact, _) = duckPaths("select k from t where d = '2000-02-29' order by k", tables)
    val _ = exact
    val (typed, _) = duckPaths("select k from t where d < DATE '2024-01-01' order by k", tables)
    val _ = typed
    val (cast, _) =
      duckPaths("select k from t where d >= CAST('2024-01-01' AS DATE) order by k", tables)
    val _ = cast
    val (between, _) = duckPaths(
      "select k from t where d between '2024-01-01' and '2024-12-31' order by k",
      tables,
    )
    val _ = between
  }

  "timestamp columns compared with string, typed and cast literals" should "match DuckDB" in {
    val (dateTyped, _) =
      duckPaths("select k from t where ts < DATE '2024-01-02' order by k", tables)
    val _ = dateTyped
    val (timestampTyped, _) = duckPaths(
      "select k from t where ts >= TIMESTAMP '2024-01-01 00:00:00' order by k",
      tables,
    )
    val _ = timestampTyped
    val (string, _) =
      duckPaths("select k from t where ts = '2024-12-31 23:59:59' order by k", tables)
    val _ = string
    val (cast, _) = duckPaths(
      "select k from t where ts >= CAST('2024-01-01' AS TIMESTAMP) order by k",
      tables,
    )
    val _ = cast
    val (dateString, _) = duckPaths("select k from t where ts >= '2024-01-01' order by k", tables)
    val _ = dateString
  }

  "a date projection with a typed literal filter" should "agree on every path" in {
    val expected = List(
      Vector(
        Cell.Int32(1),
        Cell.Date(day("1969-12-31")),
        Cell.Timestamp(micros("2024-12-31 23:59:59")),
      ),
    )
    val (columnar, _) =
      samePaths("select k, d, ts from t where d = DATE '1969-12-31' order by k", tables)
    columnar shouldBe expected
  }

  "bare CAST projections" should "be refused" in {
    refused(
      "select CAST('2024-01-01' AS DATE), CAST('2024-01-01 12:00:00' AS TIMESTAMP)",
      "not supported",
      tables,
    )
  }

  private def tables: Map[String, Dataset[Row]] =
    Map(
      "t" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2, 3, 4, 5, 6)),
          WideInput.nullableDates(
            "d",
            Array(
              day("1969-12-31"),
              day("2000-02-29"),
              day("2024-12-31"),
              day("1900-01-01"),
              day("2024-01-01"),
              0,
            ),
            Array(true, true, true, true, true, false),
          ),
          WideInput.nullableTimestamps(
            "ts",
            Array(
              micros("2024-12-31 23:59:59"),
              micros("1969-12-31 00:00:00"),
              micros("2000-02-29 12:34:56"),
              micros("1900-01-01 01:02:03"),
              micros("2024-01-01 00:00:00"),
              0L,
            ),
            Array(true, true, true, true, true, false),
          ),
        ),
        1,
      ),
    )

  private def day(text: String): Int = DateRule.parseDay(text).getOrElse(sys.error(text))
  private def micros(text: String): Long = DateRule.parseMicros(text).getOrElse(sys.error(text))
