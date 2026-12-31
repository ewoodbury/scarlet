package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * A group key that is integer arithmetic on another group key groups by the base key only (615).
 */
final class TestSqlDerivedGroupKeys615 extends AnyFlatSpec with Matchers with SqlBatch:

  private val input: Map[String, Dataset[Row]] = Map(
    "t" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("k", Array(1, 2, 2, 3)),
        WideInput.ints("v", Array(10, 20, 30, 40)),
      ),
      2,
    ),
  )

  "GROUP BY k, k - 1" should "match the row oracle" in {
    val (columnar, plain, _) = both(
      "select k, k - 1 as prev, count(*) as n, sum(v) as total from t group by k, k - 1 order by k",
      input,
    )
    columnar.map(_.cells) shouldBe plain.map(_.cells)
    columnar.map(_.cells) shouldBe List(
      Vector(Cell.Int32(1), Cell.Int32(0), Cell.Int64(1L), Cell.Int64(10L)),
      Vector(Cell.Int32(2), Cell.Int32(1), Cell.Int64(2L), Cell.Int64(50L)),
      Vector(Cell.Int32(3), Cell.Int32(2), Cell.Int64(1L), Cell.Int64(40L)),
    )
  }

  "GROUP BY k, k + 1, k * 2" should "match the row oracle" in {
    val (columnar, plain, _) = both(
      "select k, k + 1 as next, k * 2 as twice, count(*) as n from t group by k, k + 1, k * 2 order by k",
      input,
    )
    columnar.map(_.cells) shouldBe plain.map(_.cells)
    columnar.map(_.cells) shouldBe List(
      Vector(Cell.Int32(1), Cell.Int32(2), Cell.Int32(2), Cell.Int64(1L)),
      Vector(Cell.Int32(2), Cell.Int32(3), Cell.Int32(4), Cell.Int64(2L)),
      Vector(Cell.Int32(3), Cell.Int32(4), Cell.Int32(6), Cell.Int64(1L)),
    )
  }

  "a null base key" should "keep the null group like the row oracle" in {
    val withNulls = Map(
      "t" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.nullableInts("k", Array(1, 0, 2), Array(true, false, true)),
          WideInput.ints("v", Array(10, 20, 30)),
        ),
        1,
      ),
    )
    val (columnar, plain, _) = both(
      "select k, k - 1 as prev, count(*) as n, sum(v) as total from t group by k, k - 1 order by k",
      withNulls,
    )
    columnar.map(_.cells) shouldBe plain.map(_.cells)
    columnar.map(_.cells) shouldBe List(
      Vector(Cell.Int32(1), Cell.Int32(0), Cell.Int64(1L), Cell.Int64(10L)),
      Vector(Cell.Int32(2), Cell.Int32(1), Cell.Int64(1L), Cell.Int64(30L)),
      Vector(Cell.Null, Cell.Null, Cell.Int64(1L), Cell.Int64(20L)),
    )
  }

  "GROUP BY k + 1, k (derived key first)" should "match the row oracle" in {
    val (columnar, plain, _) = both(
      "select k + 1 as next, k, count(*) as n from t group by k + 1, k order by k",
      input,
    )
    columnar.map(_.cells) shouldBe plain.map(_.cells)
    columnar.map(_.cells) shouldBe List(
      Vector(Cell.Int32(2), Cell.Int32(1), Cell.Int64(1L)),
      Vector(Cell.Int32(3), Cell.Int32(2), Cell.Int64(2L)),
      Vector(Cell.Int32(4), Cell.Int32(3), Cell.Int64(1L)),
    )
  }

  "GROUP BY k, k / 2, 10 - k (division and literal-first)" should "match the row oracle" in {
    val (columnar, plain, _) = both(
      "select k, k // 2 as half, 10 - k as rest, count(*) as n from t group by k, k // 2, 10 - k order by k",
      input,
    )
    columnar.map(_.cells) shouldBe plain.map(_.cells)
    columnar.map(_.cells) shouldBe List(
      Vector(Cell.Int32(1), Cell.Int32(0), Cell.Int32(9), Cell.Int64(1L)),
      Vector(Cell.Int32(2), Cell.Int32(1), Cell.Int32(8), Cell.Int64(2L)),
      Vector(Cell.Int32(3), Cell.Int32(1), Cell.Int32(7), Cell.Int64(1L)),
    )
  }

  "independent keys" should "stay unchanged" in {
    val (columnar, plain, _) = both(
      "select k, v, count(*) as n from t group by k, v order by k, v",
      input,
    )
    columnar.map(_.cells) shouldBe plain.map(_.cells)
    columnar.map(_.cells) shouldBe List(
      Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int64(1L)),
      Vector(Cell.Int32(2), Cell.Int32(20), Cell.Int64(1L)),
      Vector(Cell.Int32(2), Cell.Int32(30), Cell.Int64(1L)),
      Vector(Cell.Int32(3), Cell.Int32(40), Cell.Int64(1L)),
    )
  }
