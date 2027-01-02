package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 1597 part 3: `median`, `quantile_cont`, `quantile_disc`, and
 * `percentile_cont(p) WITHIN GROUP (ORDER BY x)`, with result kinds matching DuckDB for ints,
 * decimals, dates (and times/timestamps), NULLs, all-NULL groups, empty input, FILTER, HAVING,
 * several workers, and the public memory error when the value array does not fit.
 */
final class TestQuantiles1597 extends AnyFlatSpec with Matchers with SqlBatch with SqlQueryCheck:

  private val day = 86_400_000_000L
  private val hour = 3_600_000_000L

  private val input: Map[String, Dataset[Row]] = table(2)(
    WideInput.nullableStrings(
      "g",
      Array("a", "a", "a", "a", "a", "b", "b", "c", "c", "", "", ""),
      Array(true, true, true, true, true, true, true, true, true, false, false, false),
    ),
    WideInput.nullableInts(
      "i",
      Array(1, 2, 0, 3, 4, 10, 20, 0, 0, 5, 6, 7),
      Array(true, true, false, true, true, true, true, false, false, true, true, true),
    ),
    WideInput.nullableLongs(
      "l",
      Array(10L, 20L, 0L, 30L, 40L, 100L, 200L, 0L, 0L, 50L, 60L, 70L),
      Array(true, true, false, true, true, true, true, false, false, true, true, true),
    ),
    WideInput.nullableDecimals(
      "dec",
      10,
      2,
      Array(100L, 200L, 0L, 400L, 800L, 1000L, 2000L, 0L, 0L, 500L, 600L, 700L),
      Array(true, true, false, true, true, true, true, false, false, true, true, true),
    ),
    WideInput.nullableDoubles(
      "f",
      Array(1.5, 2.5, 0.0, 4.0, 8.0, 10.5, 20.5, 0.0, 0.0, 5.0, 6.0, 7.0),
      Array(true, true, false, true, true, true, true, false, false, true, true, true),
    ),
    WideInput.nullableDates(
      "dt",
      Array(1, 2, 0, 3, 4, 10, 20, 0, 0, 5, 10, 15),
      Array(true, true, false, true, true, true, true, false, false, true, true, true),
    ),
    WideInput.nullableTimes(
      "tm",
      Array(1L, 2L, 0L, 3L, 4L, 10L, 20L, 0L, 0L, 5L, 10L, 15L).map(_ * hour),
      Array(true, true, false, true, true, true, true, false, false, true, true, true),
    ),
    WideInput.nullableTimestamps(
      "ts",
      Array(1L, 2L, 0L, 3L, 4L, 10L, 20L, 0L, 0L, 5L, 10L, 15L).map(_ * day),
      Array(true, true, false, true, true, true, true, false, false, true, true, true),
    ),
  )

  private def collect(
      sql: String,
      tables: Map[String, Dataset[Row]] = input,
      options: QueryOptions = QueryOptions(),
  ): List[Vector[Cell]] =
    Sql.run(sql, tables, Seq.empty, options) match
      case QueryResult.Rows(rows) => rows.collect().toList.map(_.cells)
      case other => fail(s"expected rows, got $other")

  "median, quantile_cont, and quantile_disc" should "agree on ints with NULLs" in {
    agreePaths(
      """select g, median(i), quantile_cont(i, 0.25), quantile_cont(i, 0.9),
        |       quantile_disc(i, 0.25), quantile_disc(i, 0.5), quantile_disc(i, 0.9)
        |from t group by g order by g""".stripMargin,
      List(
        Vector(
          Cell.Utf8("a"),
          Cell.Float64(2.5),
          Cell.Float64(1.75),
          Cell.Float64(3.7),
          Cell.Int32(1),
          Cell.Int32(2),
          Cell.Int32(4),
        ),
        Vector(
          Cell.Utf8("b"),
          Cell.Float64(15.0),
          Cell.Float64(12.5),
          Cell.Float64(19.0),
          Cell.Int32(10),
          Cell.Int32(10),
          Cell.Int32(20),
        ),
        Vector(
          Cell.Utf8("c"),
          Cell.Null,
          Cell.Null,
          Cell.Null,
          Cell.Null,
          Cell.Null,
          Cell.Null,
        ),
        Vector(
          Cell.Null,
          Cell.Float64(6.0),
          Cell.Float64(5.5),
          Cell.Float64(6.800000000000001),
          Cell.Int32(5),
          Cell.Int32(6),
          Cell.Int32(7),
        ),
      ),
      input,
    )
  }

  "median, quantile_cont, and quantile_disc" should "agree on decimals, doubles, dates, times, and timestamps" in {
    agreePaths(
      """select g, median(dec), quantile_cont(dec, 0.25), quantile_cont(dec, 0.9),
        |       quantile_disc(dec, 0.25), quantile_disc(dec, 0.9),
        |       median(f), quantile_cont(f, 0.25), quantile_cont(f, 0.9),
        |       quantile_disc(f, 0.25)
        |from t group by g order by g""".stripMargin,
      List(
        Vector(
          Cell.Utf8("a"),
          Cell.Decimal(10, 2, 300L),
          Cell.Decimal(10, 2, 175L),
          Cell.Decimal(10, 2, 680L),
          Cell.Decimal(10, 2, 100L),
          Cell.Decimal(10, 2, 800L),
          Cell.Float64(3.25),
          Cell.Float64(2.25),
          Cell.Float64(6.800000000000001),
          Cell.Float64(1.5),
        ),
        Vector(
          Cell.Utf8("b"),
          Cell.Decimal(10, 2, 1500L),
          Cell.Decimal(10, 2, 1250L),
          Cell.Decimal(10, 2, 1900L),
          Cell.Decimal(10, 2, 1000L),
          Cell.Decimal(10, 2, 2000L),
          Cell.Float64(15.5),
          Cell.Float64(13.0),
          Cell.Float64(19.5),
          Cell.Float64(10.5),
        ),
        Vector(
          Cell.Utf8("c"),
          Cell.Null,
          Cell.Null,
          Cell.Null,
          Cell.Null,
          Cell.Null,
          Cell.Null,
          Cell.Null,
          Cell.Null,
          Cell.Null,
        ),
        Vector(
          Cell.Null,
          Cell.Decimal(10, 2, 600L),
          Cell.Decimal(10, 2, 550L),
          Cell.Decimal(10, 2, 680L),
          Cell.Decimal(10, 2, 500L),
          Cell.Decimal(10, 2, 700L),
          Cell.Float64(6.0),
          Cell.Float64(5.5),
          Cell.Float64(6.800000000000001),
          Cell.Float64(5.0),
        ),
      ),
      input,
    )
    agreePaths(
      """select g, median(dt), quantile_cont(dt, 0.25), quantile_cont(dt, 0.9),
        |       quantile_disc(dt, 0.25), quantile_disc(dt, 0.9),
        |       median(ts), quantile_disc(ts, 0.25),
        |       median(tm), quantile_cont(tm, 0.25), quantile_disc(tm, 0.25)
        |from t group by g order by g""".stripMargin,
      List(
        Vector(
          Cell.Utf8("a"),
          Cell.Timestamp(2 * day + day / 2),
          Cell.Timestamp(day + 3 * day / 4),
          Cell.Timestamp(3 * day + 7 * day / 10),
          Cell.Date(1),
          Cell.Date(4),
          Cell.Timestamp(2 * day + day / 2),
          Cell.Timestamp(day),
          Cell.Time(2 * hour + hour / 2),
          Cell.Time(hour + 3 * hour / 4),
          Cell.Time(hour),
        ),
        Vector(
          Cell.Utf8("b"),
          Cell.Timestamp(15 * day),
          Cell.Timestamp(10 * day + 5 * day / 2),
          Cell.Timestamp(19 * day),
          Cell.Date(10),
          Cell.Date(20),
          Cell.Timestamp(15 * day),
          Cell.Timestamp(10 * day),
          Cell.Time(15 * hour),
          Cell.Time(12 * hour + hour / 2),
          Cell.Time(10 * hour),
        ),
        Vector(
          Cell.Utf8("c"),
          Cell.Null,
          Cell.Null,
          Cell.Null,
          Cell.Null,
          Cell.Null,
          Cell.Null,
          Cell.Null,
          Cell.Null,
          Cell.Null,
          Cell.Null,
        ),
        Vector(
          Cell.Null,
          Cell.Timestamp(10 * day),
          Cell.Timestamp(5 * day + 5 * day / 2),
          Cell.Timestamp(14 * day),
          Cell.Date(5),
          Cell.Date(15),
          Cell.Timestamp(10 * day),
          Cell.Timestamp(5 * day),
          Cell.Time(10 * hour),
          Cell.Time(5 * hour + 5 * hour / 2),
          Cell.Time(5 * hour),
        ),
      ),
      input,
    )
  }

  "percentile_cont and percentile_disc WITHIN GROUP" should "agree with DuckDB" in {
    agreePaths(
      """select g, percentile_cont(0.25) within group (order by i),
        |       percentile_disc(0.25) within group (order by i),
        |       percentile_cont(0.25) within group (order by i desc),
        |       percentile_cont(0.9) within group (order by i desc),
        |       percentile_disc(0.5) within group (order by i desc)
        |from t group by g order by g""".stripMargin,
      List(
        Vector(
          Cell.Utf8("a"),
          Cell.Float64(1.75),
          Cell.Int32(1),
          Cell.Float64(3.25),
          Cell.Float64(1.2999999999999998),
          Cell.Int32(3),
        ),
        Vector(
          Cell.Utf8("b"),
          Cell.Float64(12.5),
          Cell.Int32(10),
          Cell.Float64(17.5),
          Cell.Float64(11.0),
          Cell.Int32(20),
        ),
        Vector(
          Cell.Utf8("c"),
          Cell.Null,
          Cell.Null,
          Cell.Null,
          Cell.Null,
          Cell.Null,
        ),
        Vector(
          Cell.Null,
          Cell.Float64(5.5),
          Cell.Int32(5),
          Cell.Float64(6.5),
          Cell.Float64(5.199999999999999),
          Cell.Int32(6),
        ),
      ),
      input,
    )
    agreePaths(
      """select g, percentile_cont(0.25) within group (order by dec),
        |       percentile_cont(0.25) within group (order by dt),
        |       percentile_disc(0.25) within group (order by dt)
        |from t group by g order by g""".stripMargin,
      List(
        Vector(
          Cell.Utf8("a"),
          Cell.Decimal(10, 2, 175L),
          Cell.Timestamp(day + 3 * day / 4),
          Cell.Date(1),
        ),
        Vector(
          Cell.Utf8("b"),
          Cell.Decimal(10, 2, 1250L),
          Cell.Timestamp(10 * day + 5 * day / 2),
          Cell.Date(10),
        ),
        Vector(Cell.Utf8("c"), Cell.Null, Cell.Null, Cell.Null),
        Vector(
          Cell.Null,
          Cell.Decimal(10, 2, 550L),
          Cell.Timestamp(5 * day + 5 * day / 2),
          Cell.Date(5),
        ),
      ),
      input,
    )
  }

  "quantile aggregates" should "match negative quantiles and FILTER" in {
    agreePaths(
      """select g, quantile_cont(i, -0.1), quantile_disc(i, -1.0)
        |from t group by g order by g""".stripMargin,
      List(
        Vector(Cell.Utf8("a"), Cell.Float64(3.7), Cell.Int32(1)),
        Vector(Cell.Utf8("b"), Cell.Float64(19.0), Cell.Int32(10)),
        Vector(Cell.Utf8("c"), Cell.Null, Cell.Null),
        Vector(Cell.Null, Cell.Float64(6.800000000000001), Cell.Int32(5)),
      ),
      input,
    )
    agreePaths(
      """select g, median(i) filter (where i > 2),
        |       quantile_cont(i, 0.25) filter (where i > 2),
        |       quantile_disc(i, 0.25) filter (where i > 2)
        |from t group by g order by g""".stripMargin,
      List(
        Vector(Cell.Utf8("a"), Cell.Float64(3.5), Cell.Float64(3.25), Cell.Int32(3)),
        Vector(Cell.Utf8("b"), Cell.Float64(15.0), Cell.Float64(12.5), Cell.Int32(10)),
        Vector(Cell.Utf8("c"), Cell.Null, Cell.Null, Cell.Null),
        Vector(Cell.Null, Cell.Float64(6.0), Cell.Float64(5.5), Cell.Int32(5)),
      ),
      input,
    )
    agreePaths(
      """select g, percentile_cont(0.5) within group (order by i) filter (where i > 2),
        |       percentile_disc(0.25) within group (order by i) filter (where i > 2)
        |from t group by g order by g""".stripMargin,
      List(
        Vector(Cell.Utf8("a"), Cell.Float64(3.5), Cell.Int32(3)),
        Vector(Cell.Utf8("b"), Cell.Float64(15.0), Cell.Int32(10)),
        Vector(Cell.Utf8("c"), Cell.Null, Cell.Null),
        Vector(Cell.Null, Cell.Float64(6.0), Cell.Int32(5)),
      ),
      input,
    )
  }

  "quantile aggregates" should "work in HAVING" in {
    agreePaths(
      "select g, median(i) as m from t group by g having median(i) >= 6 order by g",
      List(
        Vector(Cell.Utf8("b"), Cell.Float64(15.0)),
        Vector(Cell.Null, Cell.Float64(6.0)),
      ),
      input,
    )
    agreePaths(
      "select g, count(*) from t group by g having quantile_disc(i, 0.9) = 4 order by g",
      List(Vector(Cell.Utf8("a"), Cell.Int64(5L))),
      input,
    )
    agreePaths(
      """select g, percentile_cont(0.5) within group (order by i) as m
        |from t group by g
        |having percentile_cont(0.5) within group (order by i) > 6 order by g""".stripMargin,
      List(Vector(Cell.Utf8("b"), Cell.Float64(15.0))),
      input,
    )
  }

  "quantile aggregates" should "answer empty and ungrouped input" in {
    val empty = collect(
      "select median(i), quantile_cont(i, 0.25), quantile_disc(i, 0.25) from t where 1 = 0",
    )
    empty shouldBe List(Vector(Cell.Null, Cell.Null, Cell.Null))
    agreePaths(
      "select median(i), quantile_cont(i, 0.25), quantile_disc(i, 0.25) from t where 1 = 0",
      List(Vector(Cell.Null, Cell.Null, Cell.Null)),
      input,
    )
    agreePaths(
      "select g, median(i) from t where 1 = 0 group by g order by g",
      List.empty,
      input,
    )
    agreePaths(
      """select median(i), quantile_cont(i, 0.25), quantile_disc(i, 0.25),
        |       quantile_cont(i, 0.9), quantile_disc(i, 0.9)
        |from t""".stripMargin,
      List(
        Vector(
          Cell.Float64(5.0),
          Cell.Float64(3.0),
          Cell.Int32(3),
          Cell.Float64(12.000000000000002),
          Cell.Int32(20),
        ),
      ),
      input,
    )
  }

  "quantile aggregates" should "agree over more than one batch" in {
    val rows = 12000
    val big = DatasetPlans.ofColumns(
      Vector(
        WideInput.strings("g", Array.tabulate(rows)(r => s"g${r % 4}")),
        WideInput.ints("i", Array.tabulate(rows)(identity)),
      ),
      4,
    )
    val expected = (0 until 4).map { group =>
      Vector[Cell](
        Cell.Utf8(s"g$group"),
        Cell.Float64(group + 5998.0),
        Cell.Float64(group + 2999.0),
        Cell.Int32(group + 10796),
      )
    }.toList
    agreePaths(
      """select g, median(i), quantile_cont(i, 0.25), quantile_disc(i, 0.9)
        |from t group by g order by g""".stripMargin,
      expected,
      Map("t" -> big),
    )
  }

  "quantile aggregates" should "fail with the public memory error when the value array does not fit" in {
    val big = DatasetPlans.ofColumns(
      Vector(WideInput.ints("i", Array.tabulate(20000)(identity))),
      2,
    )
    val ex = intercept[MemoryLimitExceededException] {
      val _ = collect(
        "select median(i) from t",
        Map("t" -> big),
        QueryOptions(memoryLimitBytes = Some(64L)),
      )
    }
    ex.limitBytes shouldBe 64L
    val generous = collect(
      "select median(i) from t",
      Map("t" -> big),
      QueryOptions(memoryLimitBytes = Some(1L << 30)),
    )
    generous shouldBe List(Vector(Cell.Float64(9999.5)))
  }

  "quantile aggregates" should "refuse bad parameters and kinds" in {
    refused("select quantile_cont(i, 1.5) from t", "parameter must be in", input)
    refused("select quantile_disc(i, i) from t", "constant number", input)
    refused("select quantile_cont(i, null) from t", "must not be null", input)
    refused("select quantile_disc(g, 0.5) from t", "quantile_disc of", input)
  }
