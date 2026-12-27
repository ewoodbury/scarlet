package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * A group on an inner join's key groups each side first (`JoinedGroup`). Each case compares the
 * rows with the same statement grouped on `k + 0`, which the rule does not take, so the staged
 * join groups the matched pairs. Keys repeat on both sides, some keys and values are null, and
 * some keys match nothing.
 */
class TestSqlJoinGroup extends AnyFlatSpec with Matchers with SqlBatch:

  private val tables = Map(
    "t" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableInts(
          "k",
          Array.tabulate(300)(row => row % 23 - 3),
          Array.tabulate(300)(row => row % 31 != 0),
        ),
        WideInput.nullableInts(
          "v",
          Array.tabulate(300)(row => (row * 7919) % 2001 - 1000),
          Array.tabulate(300)(row => row % 7 != 0),
        ),
        WideInput.longs("big", Array.tabulate(300)(row => Long.MaxValue - row.toLong)),
      ),
      3,
    ),
    "s" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableInts(
          "k",
          Array.tabulate(80)(row => row % 17),
          Array.tabulate(80)(row => row % 13 != 0),
        ),
        WideInput.nullableInts(
          "w",
          Array.tabulate(80)(row => (row * 31) % 97 - 40),
          Array.tabulate(80)(row => row % 5 != 0),
        ),
        WideInput.nullableStrings(
          "name",
          Array.tabulate(80)(row => s"n${(row * 37) % 19}"),
          Array.tabulate(80)(row => row % 6 != 0),
        ),
      ),
      2,
    ),
  )

  private def rows(sql: String): Vector[String] =
    Sql.run(sql, tables) match
      case QueryResult.Rows(found) => found.collect().toVector.map(_.cells.mkString(",")).sorted
      case QueryResult.Value(Some(_), _) => fail(s"expected rows: $sql")

      case QueryResult.Value(None, _) => fail("expected a scalar value")
  private def same(select: String, where: String = ""): Unit =
    val from = s"from t join s on t.k = s.k $where"
    val pushed = rows(s"select t.k, $select $from group by t.k")
    pushed.nonEmpty shouldBe true
    pushed shouldBe rows(s"select t.k + 0, $select $from group by t.k + 0")

  "a group on the join key" should "match the pair group for sums, min, max, and a present count" in {
    same("sum(t.v), sum(s.w), min(s.w), max(t.v), count(s.w)")
  }

  it should "refuse a long sum overflow like the pair sum" in {
    val failure = the[IllegalArgumentException] thrownBy {
      val _ = rows("select t.k, sum(t.big), count(*) from t join s on t.k = s.k group by t.k")
    }
    failure.getMessage should include("sum overflows 64-bit integer")
    val pairFailure = the[IllegalArgumentException] thrownBy {
      val _ = rows(
        "select t.k + 0, sum(t.big), count(*) from t join s on t.k = s.k group by t.k + 0",
      )
    }
    pairFailure.getMessage should include("sum overflows 64-bit integer")
  }

  it should "keep filters on both sides" in {
    same("sum(t.v), max(s.w)", "where t.v >= 0 and s.w < 30")
  }

  it should "leave a distinct count on the pair group" in {
    same("count(distinct s.w), sum(t.v)")
  }

  it should "take a string min and max from the right side" in {
    same("min(s.name), max(s.name), sum(t.v)")
  }

  it should "count rows beside a present count" in {
    same("count(*), count(s.w), count(t.v)")
    rows("select k, count(*), count(v) from t group by k").size shouldBe 23
  }
