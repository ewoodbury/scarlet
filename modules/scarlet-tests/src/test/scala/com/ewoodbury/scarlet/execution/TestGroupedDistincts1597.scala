package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1597 part 1: several `count(distinct ...)` measures in one grouped select, beside
 * `sum` and `avg`, with `NULL`s, a null key group, a group whose measures are all null, an empty
 * input, `FILTER`, `HAVING`, and more than one batch (140,000 rows). Every query agrees with
 * DuckDB through [[SqlQueryCheck.agreePaths]].
 */
final class TestGroupedDistincts1597 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val input: Map[String, Dataset[Row]] = table(2)(
    WideInput.nullableStrings(
      "g",
      Array("a", "a", "a", "a", "b", "b", "b", "", "", "", "c", "c"),
      Array(true, true, true, true, true, true, true, false, false, false, true, true),
    ),
    WideInput.nullableInts(
      "i",
      Array(1, 1, 2, 0, 2, 2, 3, 0, 5, 5, 0, 0),
      Array(true, true, true, false, true, true, true, false, true, true, false, false),
    ),
    WideInput.nullableLongs(
      "j",
      Array(10L, 20L, 20L, 0L, 30L, 30L, 0L, 0L, 50L, 50L, 0L, 0L),
      Array(true, true, true, false, true, true, false, false, true, true, false, false),
    ),
    WideInput.nullableStrings(
      "s",
      Array("p", "p", "q", "", "q", "r", "", "", "s", "s", "", ""),
      Array(true, true, true, false, true, true, false, false, true, true, false, false),
    ),
    WideInput.nullableDecimals(
      "d",
      10,
      2,
      Array(100L, 100L, 250L, 0L, 250L, 300L, 0L, 0L, 400L, 400L, 0L, 0L),
      Array(true, true, true, false, true, true, false, false, true, true, false, false),
    ),
  )

  "several distinct counts beside sum and avg" should "agree with DuckDB" in {
    agreePaths(
      """select g, sum(j), avg(j), count(distinct i), count(distinct j),
        |       count(distinct s), count(distinct d)
        |from t group by g order by g""".stripMargin,
      List(
        Vector(
          Cell.Utf8("a"),
          Cell.Int64(50L),
          Cell.Float64(50.0 / 3.0),
          Cell.Int64(2L),
          Cell.Int64(2L),
          Cell.Int64(2L),
          Cell.Int64(2L),
        ),
        Vector(
          Cell.Utf8("b"),
          Cell.Int64(60L),
          Cell.Float64(30.0),
          Cell.Int64(2L),
          Cell.Int64(1L),
          Cell.Int64(2L),
          Cell.Int64(2L),
        ),
        Vector(
          Cell.Utf8("c"),
          Cell.Null,
          Cell.Null,
          Cell.Int64(0L),
          Cell.Int64(0L),
          Cell.Int64(0L),
          Cell.Int64(0L),
        ),
        Vector(
          Cell.Null,
          Cell.Int64(100L),
          Cell.Float64(50.0),
          Cell.Int64(1L),
          Cell.Int64(1L),
          Cell.Int64(1L),
          Cell.Int64(1L),
        ),
      ),
      input,
    )
  }

  "several distinct counts" should "work with FILTER" in {
    agreePaths(
      """select g, count(distinct i) filter (where j >= 20) as di,
        |       count(distinct s) filter (where j < 20) as ds
        |from t group by g order by g""".stripMargin,
      List(
        Vector(Cell.Utf8("a"), Cell.Int64(2L), Cell.Int64(1L)),
        Vector(Cell.Utf8("b"), Cell.Int64(1L), Cell.Int64(0L)),
        Vector(Cell.Utf8("c"), Cell.Int64(0L), Cell.Int64(0L)),
        Vector(Cell.Null, Cell.Int64(1L), Cell.Int64(0L)),
      ),
      input,
    )
  }

  "several distinct counts" should "work with HAVING" in {
    agreePaths(
      """select g, count(distinct i) as di, count(distinct s) as ds
        |from t group by g
        |having count(distinct i) >= 2 and count(distinct s) >= 2
        |order by g""".stripMargin,
      List(
        Vector(Cell.Utf8("a"), Cell.Int64(2L), Cell.Int64(2L)),
        Vector(Cell.Utf8("b"), Cell.Int64(2L), Cell.Int64(2L)),
      ),
      input,
    )
  }

  "a hidden HAVING distinct count" should "work beside a selected distinct count" in {
    agreePaths(
      """select g, count(distinct i) as di
        |from t group by g having count(distinct s) > 1 order by g""".stripMargin,
      List(
        Vector(Cell.Utf8("a"), Cell.Int64(2L)),
        Vector(Cell.Utf8("b"), Cell.Int64(2L)),
      ),
      input,
    )
  }

  "several distinct counts" should "give no rows on an empty grouped input" in {
    agreePaths(
      "select g, count(distinct i), count(distinct s) from t where 1 = 0 group by g order by g",
      List.empty,
      input,
    )
  }

  "several distinct counts over more than one batch" should "agree with DuckDB" in {
    val rows = 140000
    val big = DatasetPlans.ofColumns(
      Vector(
        WideInput.strings("g", Array.tabulate(rows)(r => s"g${r % 4}")),
        WideInput.nullableInts(
          "i",
          Array.tabulate(rows)(r => r % 5),
          Array.tabulate(rows)(r => r % 7 != 0),
        ),
        WideInput.longs("j", Array.tabulate(rows)(r => (r % 1000).toLong)),
        WideInput.nullableStrings(
          "s",
          Array.tabulate(rows)(r => s"s${r % 3}"),
          Array.tabulate(rows)(r => r % 11 != 0),
        ),
      ),
      2,
    )
    def row(key: String, sum: Long, avg: Double): Vector[Cell] =
      Vector(
        Cell.Utf8(key),
        Cell.Int64(sum),
        Cell.Float64(avg),
        Cell.Int64(5L),
        Cell.Int64(250L),
        Cell.Int64(3L),
      )
    agreePaths(
      """select g, sum(j), avg(j), count(distinct i), count(distinct j), count(distinct s)
        |from t group by g order by g""".stripMargin,
      List(
        row("g0", 17430000L, 498.0),
        row("g1", 17465000L, 499.0),
        row("g2", 17500000L, 500.0),
        row("g3", 17535000L, 501.0),
      ),
      Map("t" -> big),
    )
  }
