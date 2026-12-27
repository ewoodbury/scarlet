package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, WideFields, WideInput}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Binding a projection of many computed columns derives each plan node's schema a bounded number
 * of times, not once per earlier step (assignment 670, ClickBench Q29).
 */
class TestPlanSchemaLinear670 extends AnyFlatSpec with Matchers with SqlBatch:

  private def hits: Map[String, Dataset[Row]] =
    table(1)(WideInput.ints("w", Array(1, 2, 3, 4)))

  private def derivedFor(count: Int): Long =
    val sums = (0 until count).map(n => s"sum(w + $n)").mkString(", ")
    val sql = s"select $sums from t"
    EngineConfig.set(base.copy(columnarExecution = true))
    val before = WideFields.derivedSchemasForTest
    Sql.run(sql, hits) match
      case QueryResult.Rows(result) => result.collect().headOption.map(_.cells.size) shouldBe Some(count)
      case QueryResult.Value(_, _) => fail("expected rows")
    WideFields.derivedSchemasForTest - before

  "binding 90 computed columns" should "derive schemas linearly" in {
    val small = derivedFor(20)
    val large = derivedFor(90)
    info(s"derived schemas: 20 columns -> $small, 90 columns -> $large")
    large should be < (small * 6 + 40)
    large should be < 90L * 12
  }
