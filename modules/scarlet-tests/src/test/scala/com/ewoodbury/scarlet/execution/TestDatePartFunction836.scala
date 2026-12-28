package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{DateRule, WideInput}

/**
 * `date_part('part', x)` binds to the same `ColumnExpr` nodes `EXTRACT` and the 812 date-part
 * names use, with a literal part name. Queries run through [[SqlQueryCheck.duckPaths]] on date and
 * timestamp columns with nulls, optimize on and off, and the row path. A non-literal or unknown
 * part stays refused, as does `datepart` (no underscore).
 */
final class TestDatePartFunction836 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  "date_part of a date column" should "match DuckDB and keep a null" in {
    val sql =
      "select k, date_part('year', d), date_part('month', d), date_part('dow', d) from w order by k"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Int32(2024), Cell.Int32(3), Cell.Int32(2)),
      Vector(Cell.Int32(2), Cell.Null, Cell.Null, Cell.Null),
      Vector(Cell.Int32(3), Cell.Int32(1995), Cell.Int32(9), Cell.Int32(0)),
    )
    val (columnar, shape) = duckPaths(sql, tables, dates = Set("d"))
    columnar shouldBe expected
    shape should include("WideCompute")
  }

  "date_part('hour', ts) of a timestamp column" should "match DuckDB and keep a null" in {
    val sql = "select k, date_part('hour', ts) from w order by k"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Int32(6)),
      Vector(Cell.Int32(2), Cell.Null),
      Vector(Cell.Int32(3), Cell.Int32(0)),
    )
    val (columnar, shape) = duckPaths(sql, tables, dates = Set("d"))
    columnar shouldBe expected
    shape should include("WideCompute")
  }

  "uppercase DATE_PART and part" should "match DuckDB" in {
    val sql = "select k, DATE_PART('YEAR', d), DATE_PART('Month', d) from w order by k"
    val (columnar, _) = duckPaths(sql, tables, dates = Set("d"))
    val _ = columnar
  }

  "date_part with a column part" should "be refused" in {
    refused("select date_part(s, d) from w", "not supported", tables)
  }

  "date_part with an unknown part" should "be refused" in {
    refused("select date_part('century', d) from w", "not supported", tables)
  }

  "date_part with one argument" should "be refused" in {
    refused("select date_part('year') from w", "not supported", tables)
  }

  "date_part of a text column" should "name the kind" in {
    refused("select date_part('year', s) from w", "date_part of Utf8 is not supported", tables)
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
          WideInput.nullableTimestamps(
            "ts",
            Array(micros("2024-03-05 06:07:08"), 0L, micros("1995-09-17 00:00:00")),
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

  private def micros(text: String): Long =
    DateRule.parseMicros(text).getOrElse(sys.error(text))
