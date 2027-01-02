package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 1597 part 2: `any_value`, `first`, and `last`. `any_value` is the first non-null
 * value of a group; `first` and `last` keep the first and last row values, including NULLs.
 * Covered against DuckDB with NULLs, null keys, an all-null group, an empty table, `FILTER`,
 * `HAVING`, hidden HAVING aggregates, and several workers over more than one batch.
 */
final class TestPickAggregates1597
    extends AnyFlatSpec
    with Matchers
    with SqlBatch
    with SqlQueryCheck:

  private val input: Map[String, Dataset[Row]] = table(2)(
    WideInput.nullableStrings(
      "g",
      Array("a", "a", "a", "b", "b", "b", "c", "c", "", ""),
      Array(true, true, true, true, true, true, true, true, false, false),
    ),
    WideInput.nullableInts(
      "i",
      Array(0, 10, 20, 5, 5, 0, 0, 0, 7, 0),
      Array(false, true, true, true, true, false, false, false, true, false),
    ),
    WideInput.nullableLongs(
      "j",
      Array(10L, 20L, 30L, 40L, 50L, 60L, 0L, 0L, 80L, 90L),
      Array(true, true, true, true, true, true, false, false, true, true),
    ),
    WideInput.nullableStrings(
      "s",
      Array("x", "y", "", "", "", "", "", "", "z", "w"),
      Array(true, true, false, true, true, false, false, false, true, true),
    ),
    WideInput.nullableDoubles(
      "d",
      Array(1.0, 2.5, 0.0, 0.0, 3.5, 0.0, 0.0, 0.0, 4.0, 0.0),
      Array(true, true, false, true, true, false, false, false, true, false),
    ),
    WideInput.nullableDecimals(
      "dec",
      10,
      2,
      Array(120L, 250L, 0L, 0L, 350L, 0L, 0L, 0L, 400L, 0L),
      Array(true, true, false, true, true, false, false, false, true, false),
    ),
    WideInput.nullableDates(
      "dt",
      Array(1, 2, 0, 3, 4, 0, 0, 0, 5, 0),
      Array(true, true, false, true, true, false, false, false, true, false),
    ),
  )

  "any_value, first, and last" should "agree with DuckDB on grouped values with NULLs" in {
    val (rows, _) = duckPaths(
      """select g, any_value(i), first(i), last(i), any_value(s), first(s), last(s),
        |       any_value(d), first(d), last(d), any_value(dec), first(dec), last(dec),
        |       any_value(dt), first(dt), last(dt)
        |from t group by g order by g""".stripMargin,
      input,
    )
    rows shouldBe List(
      Vector(
        Cell.Utf8("a"),
        Cell.Int32(10),
        Cell.Null,
        Cell.Int32(20),
        Cell.Utf8("x"),
        Cell.Utf8("x"),
        Cell.Null,
        Cell.Float64(1.0),
        Cell.Float64(1.0),
        Cell.Null,
        Cell.Decimal(10, 2, 120L),
        Cell.Decimal(10, 2, 120L),
        Cell.Null,
        Cell.Date(1),
        Cell.Date(1),
        Cell.Null,
      ),
      Vector(
        Cell.Utf8("b"),
        Cell.Int32(5),
        Cell.Int32(5),
        Cell.Null,
        Cell.Utf8(""),
        Cell.Utf8(""),
        Cell.Null,
        Cell.Float64(0.0),
        Cell.Float64(0.0),
        Cell.Null,
        Cell.Decimal(10, 2, 0L),
        Cell.Decimal(10, 2, 0L),
        Cell.Null,
        Cell.Date(3),
        Cell.Date(3),
        Cell.Null,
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
        Cell.Null,
        Cell.Null,
        Cell.Null,
        Cell.Null,
        Cell.Null,
      ),
      Vector(
        Cell.Null,
        Cell.Int32(7),
        Cell.Int32(7),
        Cell.Null,
        Cell.Utf8("z"),
        Cell.Utf8("z"),
        Cell.Utf8("w"),
        Cell.Float64(4.0),
        Cell.Float64(4.0),
        Cell.Null,
        Cell.Decimal(10, 2, 400L),
        Cell.Decimal(10, 2, 400L),
        Cell.Null,
        Cell.Date(5),
        Cell.Date(5),
        Cell.Null,
      ),
    )
  }

  "any_value, first, and last" should "agree on FILTER" in {
    agreePaths(
      """select g, any_value(i) filter (where j >= 30), first(i) filter (where j >= 30),
        |       last(i) filter (where j >= 30)
        |from t group by g order by g""".stripMargin,
      List(
        Vector(Cell.Utf8("a"), Cell.Int32(20), Cell.Int32(20), Cell.Int32(20)),
        Vector(Cell.Utf8("b"), Cell.Int32(5), Cell.Int32(5), Cell.Null),
        Vector(Cell.Utf8("c"), Cell.Null, Cell.Null, Cell.Null),
        Vector(Cell.Null, Cell.Int32(7), Cell.Int32(7), Cell.Null),
      ),
      input,
    )
  }

  "any_value, first, and last" should "agree on HAVING" in {
    agreePaths(
      """select g, first(i) as fi, last(i) as li, any_value(i) as ai
        |from t group by g having any_value(i) >= 5 order by g""".stripMargin,
      List(
        Vector(Cell.Utf8("a"), Cell.Null, Cell.Int32(20), Cell.Int32(10)),
        Vector(Cell.Utf8("b"), Cell.Int32(5), Cell.Null, Cell.Int32(5)),
        Vector(Cell.Null, Cell.Int32(7), Cell.Null, Cell.Int32(7)),
      ),
      input,
    )
    agreePaths(
      """select g, count(*) from t group by g having last(i) is null order by g""".stripMargin,
      List(
        Vector(Cell.Utf8("b"), Cell.Int64(3L)),
        Vector(Cell.Utf8("c"), Cell.Int64(2L)),
        Vector(Cell.Null, Cell.Int64(2L)),
      ),
      input,
    )
    agreePaths(
      """select g, first(i) as fi, last(i) as li
        |from t group by g having first(i) is null order by g""".stripMargin,
      List(
        Vector(Cell.Utf8("a"), Cell.Null, Cell.Int32(20)),
        Vector(Cell.Utf8("c"), Cell.Null, Cell.Null),
      ),
      input,
    )
  }

  "any_value, first, and last" should "agree on the ungrouped table" in {
    agreePaths(
      "select any_value(i), first(i), last(i), any_value(s), first(s), last(s) from t",
      List(
        Vector(
          Cell.Int32(10),
          Cell.Null,
          Cell.Null,
          Cell.Utf8("x"),
          Cell.Utf8("x"),
          Cell.Utf8("w"),
        ),
      ),
      input,
    )
  }

  "any_value, first, and last" should "answer empty input and all-null groups" in {
    val _ = duckPaths(
      "select any_value(i), first(i), last(i), any_value(s), first(s), last(s) from t where 1 = 0",
      input,
    )
    agreePaths(
      "select g, any_value(i), first(i), last(i) from t where 1 = 0 group by g order by g",
      List.empty,
      input,
    )
    agreePaths(
      "select any_value(i), first(i), last(i) from t where 1 = 0",
      List(Vector(Cell.Null, Cell.Null, Cell.Null)),
      input,
    )
  }

  "any_value" should "return a non-null value of its group over more than one batch" in {
    val rows = 12000
    val big = DatasetPlans.ofColumns(
      Vector(
        WideInput.strings("g", Array.tabulate(rows)(r => s"g${r % 4}")),
        WideInput.nullableInts(
          "i",
          Array.tabulate(rows)(r => r % 97),
          Array.tabulate(rows)(r => r % 5 != 0),
        ),
        WideInput.longs("j", Array.tabulate(rows)(r => r.toLong)),
      ),
      4,
    )
    val sql = "select g, any_value(i) from t group by g order by g"
    val found = Sql.run(sql, Map("t" -> big)) match
      case QueryResult.Rows(result) => result.collect().toList.map(_.cells)
      case QueryResult.Value(Some(_), _) => fail("expected grouped rows")
      case QueryResult.Value(None, _) => fail("expected grouped rows")
    val allowed = (0 until 4).map { group =>
      val values = (0 until rows).filter(r => r % 4 == group && r % 5 != 0)
      s"g$group" -> values.map(r => r % 97).toSet
    }.toMap
    found.size shouldBe 4
    found.foreach {
      case Vector(Cell.Utf8(name), Cell.Int32(value)) =>
        allowed.getOrElse(name, fail(s"unknown group $name")) should contain(value)
      case other => fail(s"unexpected row $other")
    }
  }

  "any_value, first, and last" should "agree with DuckDB over more than one batch" in {
    val rows = 12000
    val big = DatasetPlans.ofColumns(
      Vector(
        WideInput.strings("g", Array.tabulate(rows)(r => s"g${r % 4}")),
        WideInput.nullableInts(
          "i",
          Array.tabulate(rows)(r => r % 97),
          Array.tabulate(rows)(r => r % 5 != 0),
        ),
        WideInput.longs("j", Array.tabulate(rows)(r => r.toLong)),
      ),
      4,
    )
    def row(group: Int, sum: Long, first: Cell, last: Cell): Vector[Cell] =
      Vector(Cell.Utf8(s"g$group"), Cell.Int64(3000L), Cell.Int64(sum), first, last)
    agreePaths(
      """select g, count(*), sum(j), first(i), last(i)
        |from t group by g order by g""".stripMargin,
      List(
        row(0, 17994000L, Cell.Null, Cell.Int32(11996 % 97)),
        row(1, 17997000L, Cell.Int32(1), Cell.Int32(11997 % 97)),
        row(2, 18000000L, Cell.Int32(2), Cell.Int32(11998 % 97)),
        row(3, 18003000L, Cell.Int32(3), Cell.Int32(11999 % 97)),
      ),
      Map("t" -> big),
    )
  }

  "pick aggregates" should "refuse ORDER BY inside and DISTINCT" in {
    refused(
      "select first(i order by j) from t",
      "ORDER BY in this function is not supported",
      input,
    )
    refused(
      "select any_value(i order by j) from t",
      "ORDER BY in this function is not supported",
      input,
    )
    refused(
      "select first(distinct i) from t",
      "that function is not supported: \"first(DISTINCT i)\"",
      input,
    )
  }
