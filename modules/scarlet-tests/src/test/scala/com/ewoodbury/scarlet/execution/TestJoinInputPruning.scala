package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Join-input pruning: a consumer that reads only one side's value must still get the right sum
 * when the other side's value and extra columns on both sides are pruned from the join inputs and
 * restored as placeholders at their original ordinals.
 */
class TestJoinInputPruning extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()

  private val leftKeys = Array(1, 2, 3, 2, 4)
  private val leftVals = Array(10, 20, 30, 40, 50)
  private val rightKeys = Array(2, 3, 3)
  private val rightVals = Array(100, 200, 300)

  private val source: Map[String, Dataset[Row]] = Map(
    "t" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("k", leftKeys),
        WideInput.ints("v", leftVals),
        WideInput.ints("extra", Array(7, 8, 9, 10, 11)),
      ),
      2,
    ),
    "s" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("k", rightKeys),
        WideInput.ints("w", rightVals),
        WideInput.ints("other", Array(1, 2, 3)),
      ),
      2,
    ),
  )

  private def value(sql: String): String =
    Sql.run(sql, source) match
      case QueryResult.Value(Some(result), _) => result.toString
      case QueryResult.Value(None, _) => fail(s"expected a value: $sql")
      case QueryResult.Rows(_) => fail(s"expected a value: $sql")

  "an inner join sum" should "prune the unread right value and extra columns" in {
    // Left rows with key 2 (20, 40) match one right row; key 3 (30) matches two.
    value("select sum(t.v) from t join s on t.k = s.k") shouldBe (20 + 40 + 30 + 30).toString
  }

  it should "prune the unread left value when summing the right side" in {
    value("select sum(s.w) from t join s on t.k = s.k") shouldBe (100 + 100 + 200 + 300).toString
  }

  it should "keep the left value once per match on a left join" in {
    value("select sum(t.v) from t left join s on t.k = s.k") shouldBe
      (10 + 20 + 40 + 30 + 30 + 50).toString
  }

  it should "still read every column when the query reads them all" in {
    value("select sum(t.v + s.w + t.extra + s.other) from t join s on t.k = s.k") shouldBe
      ((20 + 100 + 8 + 1) + (40 + 100 + 10 + 1) + (30 + 200 + 9 + 2) + (30 + 300 + 9 + 3)).toString
  }
