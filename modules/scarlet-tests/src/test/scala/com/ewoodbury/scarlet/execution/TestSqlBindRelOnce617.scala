package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, WideInput}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Scalar sum/min/max through `SqlRel.group` keep `main`'s empty and all-null NULL behavior (617).
 */
final class TestSqlBindRelOnce617 extends AnyFlatSpec with Matchers with SqlBatch:

  "a lone sum, min, and max over empty input" should "be null, as on main" in {
    val empty = table(1)(WideInput.ints("n", Array.emptyIntArray))
    value("select sum(n) from t", empty) shouldBe Option.empty[Long]
    value("select min(n) from t", empty) shouldBe Option.empty[Long]
    value("select max(n) from t", empty) shouldBe Option.empty[Long]
    val emptyLongs = table(1)(WideInput.longs("n", Array.emptyLongArray))
    value("select sum(n) from t", emptyLongs) shouldBe Option.empty[Long]
    value("select min(n) from t", emptyLongs) shouldBe Option.empty[Long]
    value("select max(n) from t", emptyLongs) shouldBe Option.empty[Long]
  }

  "a lone sum, min, and max over an all-null column" should "be null, as on main" in {
    val input = table(1)(WideInput.nullableLongs("n", Array(1L, 2L), Array(false, false)))
    value("select sum(n) from t", input) shouldBe Option.empty[Long]
    value("select min(n) from t", input) shouldBe Option.empty[Long]
    value("select max(n) from t", input) shouldBe Option.empty[Long]
  }

  "a lone min over a join with an all-null measure" should "be null, as on main" in {
    val tables = Map(
      "a" -> DatasetPlans.ofColumns(Vector(WideInput.ints("k", Array(1))), 1),
      "b" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("k", Array(1)),
          WideInput.nullableInts("v", Array(5), Array(false)),
        ),
        1,
      ),
    )
    value("select min(v) from a join b on a.k = b.k", tables) shouldBe Option.empty[Long]
  }

  private def value(sql: String, input: Map[String, Dataset[Row]]): Option[Long] =
    val columnar = once(sql, input, columnar = true)
    val rows = once(sql, input, columnar = false)
    columnar shouldBe rows
    columnar

  private def once(
      sql: String,
      input: Map[String, Dataset[Row]],
      columnar: Boolean,
  ): Option[Long] =
    EngineConfig.set(base.copy(columnarExecution = columnar))
    Sql.run(sql, input) match
      case QueryResult.Value(result, _) => result
      case QueryResult.Rows(_) => fail(s"expected a value: $sql")
