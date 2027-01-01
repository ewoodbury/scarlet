package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, WideInput}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/** Assignment 1590: grouped spread accumulators on text keys, nulls, decimal and special floats. */
final class TestGroupSpread1590 extends AnyFlatSpec with Matchers with SqlQueryCheck:

  private val keyPresent = Array(true, true, true, true, true, false, false)
  private val valuePresent = Array(true, true, false, true, false, true, false)
  private val decimalPresent = Array(true, true, true, false, false, true, false)
  private val table: Dataset[Row] = Dataset.fromColumns(
    Vector(
      Column.nullableUtf8("k", Array("b", "a", "a", "b", "a", "", ""), keyPresent),
      Column.nullableFloat64("x", Array(1.0, 2.0, 0.0, 1.0, 0.0, 4.0, 0.0), valuePresent),
      Column.nullableDecimal(
        "d",
        18,
        2,
        Array(100L, 200L, 300L, 0L, 0L, 500L, 0L),
        decimalPresent,
      ),
      Column.int32("one", Array(1, 1, 1, 1, 1, 1, 1)),
    ),
  )

  private def close(actual: Cell, wanted: Cell): Boolean =
    (actual, wanted) match
      case (Cell.Null, Cell.Null) => true
      case (Cell.Float64(a), Cell.Float64(b)) =>
        if java.lang.Double.isNaN(a) || java.lang.Double.isNaN(b) then
          java.lang.Double.isNaN(a) && java.lang.Double.isNaN(b)
        else if java.lang.Double.isInfinite(a) || java.lang.Double.isInfinite(b) then a == b
        else math.abs(a - b) <= 1e-12 * math.max(1.0, math.max(math.abs(a), math.abs(b)))
      case (Cell.Decimal(_, sa, va), Cell.Decimal(_, sb, vb)) =>
        java.math.BigDecimal.valueOf(va, sa).compareTo(java.math.BigDecimal.valueOf(vb, sb)) == 0
      case other => other._1 == other._2

  private def agrees(sql: String, input: Map[String, Dataset[Row]] = Map("t" -> table)): Unit =
    val ours = Sql.run(sql, input) match
      case QueryResult.Rows(rows) => rows.collect().toList.map(_.cells)
      case QueryResult.Value(value, _) =>
        List(Vector(value.map(Cell.Int64(_)).getOrElse(Cell.Null)))
    val duck = DuckConformance.query(sql, input)
    withClue(s"$sql\nours=$ours\nduck=$duck\n") {
      ours.size shouldBe duck.size
      ours.zip(duck).foreach { case (a, b) =>
        a.size shouldBe b.size
        a.zip(b).foreach { case (x, y) => close(x, y) shouldBe true }
      }
    }

  "grouped spread" should "match DuckDB on text keys, null keys and null measures" in {
    val queries = Vector(
      "select k, count(*), stddev_samp(x), stddev_pop(x), var_samp(x), var_pop(x) " +
        "from t group by k order by k nulls last",
      "select k, stddev_samp(d), stddev_pop(d), var_samp(d), var_pop(d) " +
        "from t group by k order by k nulls last",
      "select k, count(*), stddev_samp(x), var_samp(d) from t group by k order by k nulls last",
      "select k, count(*), stddev_pop(x) from t where k = 'missing' group by k",
    )
    queries.foreach(sql => agrees(sql))
  }

  it should "keep sample and population rules for one row, all null and special floats" in {
    val one = Dataset.fromColumns(
      Vector(
        Column.utf8("k", Array("a")),
        Column.float64("x", Array(7.5)),
        Column.nullableFloat64("n", Array(0.0), Array(false)),
      ),
    )
    agrees(
      "select k, stddev_samp(x), stddev_pop(x), var_samp(x), var_pop(x), " +
        "stddev_samp(n), var_pop(n) from t group by k",
      Map("t" -> one),
    )
    val special = Dataset.fromColumns(
      Vector(
        Column.utf8("k", Array("nan", "nan", "inf", "inf", "both", "both")),
        Column.float64(
          "x",
          Array(
            Double.NaN,
            1.0,
            Double.PositiveInfinity,
            1.0,
            Double.PositiveInfinity,
            Double.NegativeInfinity,
          ),
        ),
      ),
    )
    agrees(
      "select k, stddev_samp(x), var_pop(x) from t group by k order by k",
      Map("t" -> special),
    )
  }

  it should "work with several workers and keep a decimal key" in {
    val saved = EngineConfig.get
    try
      EngineConfig.set(saved.copy(threadPoolSize = 8))
      val spread = WideInput.nullableDecimals(
        "k",
        9,
        2,
        Array(100L, 100L, 200L, 0L, 200L),
        Array(true, true, true, false, true),
      )
      val decTable = DatasetPlans
        .ofColumns(
          Vector(
            spread,
            WideInput.nullableDoubles("x", Array(1.0, 2.0, 3.0, 4.0, 0.0), Array(true, true, true, true, false)),
          ),
          2,
        )
      agrees(
        "select k, stddev_samp(x), var_pop(x) from t group by k order by k nulls last",
        Map("t" -> decTable),
      )
    finally EngineConfig.set(saved)
  }
