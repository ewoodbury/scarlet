package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, WideInput}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * ClickBench Q15-Q18 and Q40 shapes: `COUNT(*)` over a large key. The classic bundle used to sum
 * the first group key, which overflowed a long; a count-only plan must not read the key at all.
 */
class TestCountOnlyOverflow_669 extends AnyFlatSpec with Matchers with SqlBatch:

  private val hits: Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        WideInput.longs(
          "UserID",
          Array(Long.MaxValue, Long.MaxValue, Long.MaxValue, -1L, -1L, 7L, Long.MinValue),
        ),
        WideInput.longs(
          "ClientIP",
          Array(10L, 10L, 20L, 10L, 20L, 30L, 40L),
        ),
        WideInput.longs(
          "SearchPhrase",
          Array(1L, 1L, 2L, 3L, 3L, 4L, 5L),
        ),
      ),
      2,
    )

  "count-only grouping" should "not sum a key whose values overflow a long" in {
    val oneKey =
      "SELECT UserID, COUNT(*) AS c FROM hits GROUP BY UserID ORDER BY c DESC LIMIT 10"
    val expectedOne = Set(
      s"${Long.MaxValue},3",
      "-1,2",
      "7,1",
      s"${Long.MinValue},1",
    )
    rows(run(oneKey, columnar = true)).toSet shouldBe expectedOne
    rows(run(oneKey, columnar = false)).toSet shouldBe expectedOne

    val twoKeys =
      "SELECT UserID, ClientIP, COUNT(*) AS c FROM hits GROUP BY UserID, ClientIP " +
        "ORDER BY c DESC LIMIT 10"
    val expectedTwo = Set(
      s"${Long.MaxValue},10,2",
      s"${Long.MaxValue},20,1",
      "-1,10,1",
      "-1,20,1",
      "7,30,1",
      s"${Long.MinValue},40,1",
    )
    rows(run(twoKeys, columnar = true)).toSet shouldBe expectedTwo
    rows(run(twoKeys, columnar = false)).toSet shouldBe expectedTwo
  }

  private def run(sql: String, columnar: Boolean): QueryResult =
    EngineConfig.set(base.copy(columnarExecution = columnar))
    Sql.run(sql, Map("hits" -> hits))

  private def rows(result: QueryResult): Vector[String] =
    result match
      case QueryResult.Rows(rows) =>
        rows.collect().toVector.map { row =>
          row.cells
            .map {
              case Cell.Int32(value) => value.toString
              case Cell.Int64(value) => value.toString
              case Cell.Float64(value) => value.toString
              case Cell.Float32(value) => value.toString
              case Cell.Utf8(value) => value
              case Cell.Null => "null"
              case other => fail(s"unexpected cell $other")
            }
            .mkString(",")
        }
      case other => fail(s"expected rows, got $other")
