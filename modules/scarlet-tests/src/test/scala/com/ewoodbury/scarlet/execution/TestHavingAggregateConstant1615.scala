package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.{EngineConfig, WideInput}
import com.ewoodbury.scarlet.core.{Row, ScarletUserFailure}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 1615. `HAVING` of an aggregate combined with arithmetic must agree with DuckDB.
 * `sum(big) + 1 > 0` drops a group whose sum is -1. A result that does not fit a 64-bit integer is
 * a named overflow refusal. DuckDB promotes `SUM(bigint)` to HUGEINT; this engine does not.
 */
final class TestHavingAggregateConstant1615 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val negative: Map[String, Dataset[Row]] = table(Array(0), Array(-1L))

  private val mixed: Map[String, Dataset[Row]] = table(
    Array(0, 1, 2, 3, 3),
    Array(-1L, 5L, 0L, -4L, -1L),
  )

  private val withNull: Map[String, Dataset[Row]] = Map(
    "t" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("n", Array(0, 1)),
        WideInput.nullableLongs("big", Array(-1L, 0L), Array(true, false)),
      ),
      1,
    ),
  )

  private val empty: Map[String, Dataset[Row]] = Map(
    "t" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("n", Array.empty[Int]),
        WideInput.longs("big", Array.empty[Long]),
      ),
      1,
    ),
  )

  private val ints: Map[String, Dataset[Row]] = Map(
    "t" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("n", Array(0, 1, 2)),
        WideInput.ints("v", Array(-1, 0, 4)),
      ),
      1,
    ),
  )

  private def table(keys: Array[Int], values: Array[Long]): Map[String, Dataset[Row]] =
    Map(
      "t" -> DatasetPlans.ofColumns(
        Vector(WideInput.ints("n", keys), WideInput.longs("big", values)),
        1,
      ),
    )

  private val having =
    "select n, count(*) as c from t group by n having "

  "HAVING of a summed bigint plus a constant" should "drop a group whose sum plus one is zero" in {
    duckPaths(having + "sum(big) + 1 > 0", negative)
    duckPaths("select sum(big) + 1 from t", negative)
    duckPaths(having + "sum(big) > 0", negative)
    duckPaths(having + "sum(big) * -1 > 0", negative)
    val keepZero = table(Array(0, 1), Array(-1L, 0L))
    duckPaths(having + "sum(big) + 1 > 0", keepZero)
    duckPaths(having + "sum(big) + 1 > 0 order by n", keepZero)
    val doubled = table(Array(0, 0), Array(-1L, -1L))
    duckPaths(having + "sum(big) + 1 > 0", doubled)
    duckPaths("select n, sum(big) from t group by n", doubled)
  }

  it should "agree with DuckDB for plus, minus, times, and each comparison" in {
    val queries = List(
      having + "sum(big) + 1 > 0 order by n",
      having + "sum(big) + 1 >= 0 order by n",
      having + "sum(big) + 1 < 0 order by n",
      having + "sum(big) + 1 <= 0 order by n",
      having + "sum(big) + 1 = 0 order by n",
      having + "sum(big) + 1 <> 0 order by n",
      having + "sum(big) - 1 < 0 order by n",
      having + "sum(big) - 1 > -2 order by n",
      having + "sum(big) * 2 < 0 order by n",
      having + "sum(big) * -1 > 0 order by n",
      having + "min(big) + 1 > 0 order by n",
      having + "max(big) - 1 < 0 order by n",
      having + "count(*) - 1 > 0 order by n",
      "select n, sum(v) as s from t group by n having sum(v) + 1 > 0 order by n",
      "select n, sum(v) as s from t group by n having sum(v) * 2 < 0 order by n",
      "select n, count(*) as c from t group by n having sum(v) - 1 < 0 order by n",
    )
    queries.foreach(sql => duckPaths(sql, if sql.contains("sum(v)") then ints else mixed))
  }

  it should "agree on null sums and an empty table" in {
    duckPaths(having + "sum(big) + 1 > 0 order by n", withNull)
    duckPaths(having + "sum(big) + 1 > 0", empty)
  }

  it should "keep a group whose sum is one below the long maximum" in {
    val top = table(Array(0), Array(Long.MaxValue - 1L))
    duckPaths(having + "sum(big) + 1 > 0", top)
    duckPaths(having + "sum(big) - 1 > 0", top)
  }

  "an aggregate expression that leaves the long range" should "name the overflow" in {
    overflow(having + "sum(big) + 1 > 0", table(Array(0), Array(Long.MaxValue)))
    overflow(having + "sum(big) - 1 < 0", table(Array(0), Array(Long.MinValue)))
    overflow(having + "sum(big) * 2 > 0", table(Array(0), Array(Long.MaxValue)))
    overflow(
      having + "sum(big) + 1 > 0",
      table(Array(0, 0), Array(Long.MaxValue, Long.MaxValue)),
    )
  }

  /** A named user refusal on every path. DuckDB's HUGEINT answer is not the contract. */
  private def overflow(sql: String, input: Map[String, Dataset[Row]]): Unit =
    List(true, false).foreach { optimize =>
      List(true, false).foreach { columnar =>
        EngineConfig.set(base.copy(optimize = optimize, columnarExecution = columnar))
        val thrown = the[ScarletUserFailure] thrownBy {
          Sql.run(sql, input) match
            case QueryResult.Rows(result) =>
              val _ = result.collect()
            case QueryResult.Value(_, _) => ()
        }
        thrown.getMessage.toLowerCase(java.util.Locale.ROOT) should include("overflow")
      }
    }
