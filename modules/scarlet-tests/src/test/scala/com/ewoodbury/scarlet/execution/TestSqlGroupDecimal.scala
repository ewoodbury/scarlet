package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Decimal sums on the grouped-aggregation fast path, including a null key and `HAVING`.
 *
 * The row engine is the oracle. A decimal key stays on the list fold and must agree too.
 */
class TestSqlGroupDecimal extends AnyFlatSpec with Matchers with SqlBatch:

  "a decimal quantity" should "keep the group whose sum exceeds 300 and keep a null key" in {
    val input = table(2)(
      WideInput.nullableStrings(
        "name",
        Array("ANN", "ANN", "ANN", "ANN", "BOB", "CAM"),
        Array(true, true, true, false, true, true),
      ),
      WideInput.ints("id", Array(1, 1, 1, 9, 2, 3)),
      WideInput.nullableDecimals(
        "qty",
        15,
        2,
        Array(20000L, 15000L, 0L, 50000L, 100L, 40000L),
        Array(true, true, false, true, true, true),
      ),
    )
    val sql =
      """select name, id, sum(qty) as total
        |from t
        |group by name, id
        |having sum(qty) > 300
        |order by id""".stripMargin
    val (columnar, plain, _) = both(sql, input)
    columnar.map(_.cells) shouldBe List(
      Vector(Cell.Utf8("ANN"), Cell.Int32(1), Cell.Decimal(18, 2, 35000L)),
      Vector(Cell.Utf8("CAM"), Cell.Int32(3), Cell.Decimal(18, 2, 40000L)),
      Vector(Cell.Null, Cell.Int32(9), Cell.Decimal(18, 2, 50000L)),
    )
    columnar.map(_.cells) shouldBe plain.map(_.cells)
  }

  it should "group a decimal key by its scaled value" in {
    val input = table(2)(
      WideInput.nullableDecimals(
        "price",
        10,
        2,
        Array(150L, 150L, 900L, 0L),
        Array(true, true, true, false),
      ),
      WideInput.decimals("qty", 12, 2, Array(200L, 200L, 50L, 900L)),
    )
    val sql =
      """select price, sum(qty) as total
        |from t
        |group by price
        |having sum(qty) > 0
        |order by price""".stripMargin
    val (columnar, plain, shape) = both(sql, input)
    shape should include("WideGroupList")
    columnar.map(_.cells) shouldBe List(
      Vector(Cell.Decimal(10, 2, 150L), Cell.Decimal(18, 2, 400L)),
      Vector(Cell.Decimal(10, 2, 900L), Cell.Decimal(18, 2, 50L)),
      Vector(Cell.Null, Cell.Decimal(18, 2, 900L)),
    )
    columnar.map(_.cells) shouldBe plain.map(_.cells)
  }
