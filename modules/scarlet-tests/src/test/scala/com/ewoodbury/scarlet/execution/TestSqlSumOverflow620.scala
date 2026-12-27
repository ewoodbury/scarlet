package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, WideInput}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/** Integer `sum` refuses signed 64-bit overflow instead of wrapping (assignment 620). */
class TestSqlSumOverflow620 extends AnyFlatSpec with Matchers with SqlBatch:

  "a grouped sum" should "refuse overflow in one group" in {
    val failure = the[IllegalArgumentException] thrownBy {
      val _ = rows(
        "select k, sum(n) from t group by k",
        table(
          WideInput.ints("k", Array(1, 1, 2)),
          WideInput.longs("n", Array(Long.MaxValue, 1L, 5L)),
        ),
      )
    }
    failure.getMessage should include("sum overflows 64-bit integer")
  }

  it should "refuse a negative overflow" in {
    val failure = the[IllegalArgumentException] thrownBy {
      val _ = run(
        "select sum(n) from t",
        table(WideInput.longs("n", Array(Long.MinValue, -1L))),
      )
    }
    failure.getMessage should include("sum overflows 64-bit integer")
  }

  it should "return the same value when the sum fits" in {
    scalar("select sum(n) from t", table(WideInput.longs("n", Array(Long.MaxValue, -1L)))) shouldBe
      Some(Long.MaxValue - 1L)
    rows(
      "select k, sum(n) from t group by k",
      table(
        WideInput.ints("k", Array(1, 1, 2)),
        WideInput.longs("n", Array(10L, 20L, -3L)),
      ),
    ).sortBy(row =>
      row.headOption match
        case Some(Cell.Int32(value)) => value
        case other => fail(s"expected an Int32 group key: $other"),
    ) shouldBe Vector(
      Vector(Cell.Int32(1), Cell.Int64(30L)),
      Vector(Cell.Int32(2), Cell.Int64(-3L)),
    )
  }

  it should "skip nulls before checking overflow" in {
    scalar(
      "select sum(n) from t",
      table(WideInput.nullableLongs("n", Array(Long.MaxValue, 0L), Array(true, false))),
    ) shouldBe Some(Long.MaxValue)
  }

  private def table(columns: WideInput*): Map[String, Dataset[Row]] =
    Map("t" -> DatasetPlans.ofColumns(columns.toVector, 1))

  private def run(sql: String, input: Map[String, Dataset[Row]]): QueryResult =
    EngineConfig.set(base.copy(columnarExecution = true))
    Sql.run(sql, input)

  private def scalar(sql: String, input: Map[String, Dataset[Row]]): Option[Long] =
    run(sql, input) match
      case QueryResult.Value(result, _) => result
      case QueryResult.Rows(_) => fail(s"expected a value: $sql")

  private def rows(sql: String, input: Map[String, Dataset[Row]]): Vector[Vector[Cell]] =
    run(sql, input) match
      case QueryResult.Rows(result) => result.collect().toVector.map(_.cells)
      case QueryResult.Value(_, _) => fail(s"expected rows: $sql")
