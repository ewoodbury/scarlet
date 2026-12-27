package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Lone `sum`, `min`, and `max` return NULL (`QueryResult.Value(None, _)`) over empty input, an
 * all-null column, an empty join, or a filter that keeps no rows. `count(*)` over empty input
 * stays `Some(0)`.
 */
class TestSqlScalarNull extends AnyFlatSpec with Matchers with SqlBatch:

  "sum, min, and max over empty input" should "be null" in {
    val input = table(1)(WideInput.ints("n", Array.emptyIntArray))
    scalar("select sum(n) from t", input) shouldBe Option.empty[Long]
    scalar("select min(n) from t", input) shouldBe Option.empty[Long]
    scalar("select max(n) from t", input) shouldBe Option.empty[Long]
  }

  "sum, min, and max over an all-null column" should "be null" in {
    val input = table(1)(
      WideInput.nullableLongs("n", Array(1L, 2L, 3L), Array(false, false, false)),
    )
    scalar("select sum(n) from t", input) shouldBe Option.empty[Long]
    scalar("select min(n) from t", input) shouldBe Option.empty[Long]
    scalar("select max(n) from t", input) shouldBe Option.empty[Long]
  }

  "sum, min, and max over a filter that keeps no rows" should "be null" in {
    val input = table(2)(WideInput.ints("n", Array(1, 2, 3)))
    scalar("select sum(n) from t where n > 100", input) shouldBe Option.empty[Long]
    scalar("select min(n) from t where n > 100", input) shouldBe Option.empty[Long]
    scalar("select max(n) from t where n > 100", input) shouldBe Option.empty[Long]
  }

  "min and max over an empty join" should "be null, not throw" in {
    val tables = Map(
      "a" -> DatasetPlans.ofColumns(Vector(WideInput.ints("k", Array(1))), 1),
      "b" -> DatasetPlans.ofColumns(
        Vector(WideInput.ints("k", Array(2)), WideInput.ints("v", Array(5))),
        1,
      ),
    )
    scalar("select min(v) from a join b on a.k = b.k", tables) shouldBe Option.empty[Long]
    scalar("select max(v) from a join b on a.k = b.k", tables) shouldBe Option.empty[Long]
  }

  "min and max over an all-null join measure" should "be null, not throw" in {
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
    scalar("select min(v) from a join b on a.k = b.k", tables) shouldBe Option.empty[Long]
    scalar("select max(v) from a join b on a.k = b.k", tables) shouldBe Option.empty[Long]
  }

  "count(*) over empty input" should "still be zero" in {
    val input = table(1)(WideInput.ints("n", Array.emptyIntArray))
    scalar("select count(*) from t", input) shouldBe Some(0L)
  }

  private def scalar(sql: String, input: Map[String, Dataset[Row]]): Option[Long] =
    Sql.run(sql, input) match
      case QueryResult.Value(result, _) => result
      case QueryResult.Rows(_) => fail(s"expected a value: $sql")
