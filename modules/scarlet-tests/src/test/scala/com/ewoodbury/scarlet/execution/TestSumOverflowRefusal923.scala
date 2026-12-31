package com.ewoodbury.scarlet.execution

import java.math.BigInteger

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.{Cell, Row}
import com.ewoodbury.scarlet.core.internal.{EngineConfig, WideInput}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * `SUM` never wraps (assignment 923), grouped and ungrouped, on every execution path (optimize
 * on/off, columnar on/off). A bigint total passing the `Long` range is refused. A decimal(15,2)
 * total passing 18 digits is exact: it is a decimal(38,2), as in DuckDB.
 */
final class TestSumOverflowRefusal923 extends AnyFlatSpec with Matchers with SqlBatch:

  private val maxDecimal: Long = 999999999999999L // 9999999999999.99 at scale 2

  private def decimalUngrouped(values: Array[Long]): Map[String, Dataset[Row]] =
    Map(
      "t" -> DatasetPlans.ofColumns(
        Vector(WideInput.decimals("d", 15, 2, values)),
        1,
      ),
    )

  private def decimalGrouped: Map[String, Dataset[Row]] =
    Map(
      "t" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("k", Array.fill(2000)(1) ++ Array(2, 2)),
          WideInput.decimals(
            "d",
            15,
            2,
            Array.fill(2000)(maxDecimal) ++ Array(10000L, 20000L),
          ),
        ),
        1,
      ),
    )

  private def longGrouped: Map[String, Dataset[Row]] =
    Map(
      "t" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 1, 2)),
          WideInput.longs("n", Array(Long.MaxValue, 1L, 5L)),
        ),
        1,
      ),
    )

  private def longUngrouped: Map[String, Dataset[Row]] =
    Map(
      "t" -> DatasetPlans.ofColumns(
        Vector(WideInput.longs("n", Array(Long.MinValue, -1L))),
        1,
      ),
    )

  /** Every execution path must throw an `IllegalArgumentException` naming the overflow. */
  private def refuseAllPaths(sql: String, input: Map[String, Dataset[Row]], needle: String): Unit =
    for (optimize <- Seq(true, false); columnar <- Seq(true, false)) {
      EngineConfig.set(base.copy(optimize = optimize, columnarExecution = columnar))
      val failure =
        the[IllegalArgumentException] thrownBy {
          Sql.run(sql, input) match
            case QueryResult.Rows(result) => result.collect()
            case QueryResult.Value(_, _) => ()
        }
      failure.getMessage should include(needle)
    }

  /** Every execution path must answer the rows `wanted`. */
  private def answerAllPaths(
      sql: String,
      input: Map[String, Dataset[Row]],
      wanted: Vector[Cell]*,
  ): Unit =
    for (optimize <- Seq(true, false); columnar <- Seq(true, false)) {
      EngineConfig.set(base.copy(optimize = optimize, columnarExecution = columnar))
      Sql.run(sql, input) match
        case QueryResult.Rows(result) => result.collect().map(_.cells).toSet shouldBe wanted.toSet
        case QueryResult.Value(value, _) => fail(s"not rows: $value")
    }

  private val total: BigInteger = BigInteger.valueOf(maxDecimal).multiply(BigInteger.valueOf(2000))

  "a decimal sum" should "answer a total passing 18 digits, ungrouped" in {
    answerAllPaths(
      "select sum(d) from t",
      decimalUngrouped(Array.fill(2000)(maxDecimal)),
      Vector(Cell.WideDecimal(38, 2, total)),
    )
  }

  it should "answer a negative total passing 18 digits, ungrouped" in {
    answerAllPaths(
      "select sum(d) from t",
      decimalUngrouped(Array.fill(2000)(-maxDecimal)),
      Vector(Cell.WideDecimal(38, 2, total.negate)),
    )
  }

  it should "answer a total passing 18 digits in one group" in {
    answerAllPaths(
      "select k, sum(d) from t group by k",
      decimalGrouped,
      Vector(Cell.Int32(1), Cell.WideDecimal(38, 2, total)),
      Vector(Cell.Int32(2), Cell.Decimal(38, 2, 30000L)),
    )
  }

  "a bigint sum" should "refuse a total passing the Long range, grouped" in {
    refuseAllPaths(
      "select k, sum(n) from t group by k",
      longGrouped,
      "sum overflows 64-bit integer",
    )
  }

  it should "answer a negative total passing the Long range, ungrouped" in {
    refuseAllPaths(
      "select sum(n) from t",
      longUngrouped,
      "sum overflows 64-bit integer",
    )
  }
