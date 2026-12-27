package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, WideInput}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/** ClickBench Q32 on several hits rows: duplicate groups, hash-colliding and extreme WatchIDs. */
class TestClickQ32_633 extends AnyFlatSpec with Matchers with SqlBatch:

  private val query =
    "SELECT WatchID, ClientIP, COUNT(*) AS c, SUM(IsRefresh), AVG(ResolutionWidth) " +
      "FROM hits WHERE SearchPhrase <> '' GROUP BY WatchID, ClientIP ORDER BY c DESC LIMIT 10"

  private val hits: Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        WideInput.longs(
          "WatchID",
          Array(1L, 1L, 1L << 32, 1L << 32, 7L, 7L, Long.MaxValue, -5L),
        ),
        WideInput.longs("ClientIP", Array(10L, 10L, 10L, 10L, 20L, 21L, 30L, 40L)),
        WideInput.longs("IsRefresh", Array(1L, 0L, 1L, 1L, 1L, 1L, 1L, 1L)),
        WideInput.longs(
          "ResolutionWidth",
          Array(100L, 200L, 300L, 400L, 50L, 60L, 70L, 80L),
        ),
        WideInput.strings(
          "SearchPhrase",
          Array("a", "a", "a", "", "b", "b", "c", "d"),
        ),
      ),
      2,
    )

  "ClickBench Q32" should "group duplicate, hash-colliding, and extreme WatchIDs" in {
    val expected = Set(
      "1,10,2,1,150.0",
      "4294967296,10,1,1,300.0",
      "7,20,1,1,50.0",
      "7,21,1,1,60.0",
      "9223372036854775807,30,1,1,70.0",
      "-5,40,1,1,80.0",
    )
    val columnar = rows(run(query, columnar = true))
    val plain = rows(run(query, columnar = false))
    columnar.toSet shouldBe expected
    plain.toSet shouldBe expected
    columnar.sorted shouldBe plain.sorted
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
