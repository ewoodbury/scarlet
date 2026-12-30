package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.Row
import com.ewoodbury.scarlet.core.internal.{EngineConfig, WideInput}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * `SUM` refuses overflow instead of wrapping (assignment 923): a decimal(15,2) total passing 18
 * digits and a bigint total passing the `Long` range, grouped and ungrouped, on every execution
 * path (optimize on/off, columnar on/off). A wider type does not exist yet, so a clear refusal is
 * the right answer; a wrapped or truncated result would be wrong.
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

  "a decimal sum" should "refuse a total passing 18 digits, ungrouped" in {
    refuseAllPaths(
      "select sum(d) from t",
      decimalUngrouped(Array.fill(2000)(maxDecimal)),
      "decimal value does not fit precision 18",
    )
  }

  it should "refuse a negative total passing 18 digits, ungrouped" in {
    refuseAllPaths(
      "select sum(d) from t",
      decimalUngrouped(Array.fill(2000)(-maxDecimal)),
      "decimal value does not fit precision 18",
    )
  }

  it should "refuse a total passing 18 digits in one group" in {
    refuseAllPaths(
      "select k, sum(d) from t group by k",
      decimalGrouped,
      "decimal value does not fit precision 18",
    )
  }

  "a bigint sum" should "refuse a total passing the Long range, grouped" in {
    refuseAllPaths(
      "select k, sum(n) from t group by k",
      longGrouped,
      "sum overflows 64-bit integer",
    )
  }

  it should "refuse a negative total passing the Long range, ungrouped" in {
    refuseAllPaths(
      "select sum(n) from t",
      longUngrouped,
      "sum overflows 64-bit integer",
    )
  }
