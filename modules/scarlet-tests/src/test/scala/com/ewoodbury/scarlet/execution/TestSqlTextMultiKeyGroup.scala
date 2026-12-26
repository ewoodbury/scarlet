package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.Row
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Multi-key grouping over dictionary-encoded text keys, with null keys dropped, decimal sums, and
 * a string+int key list. The columnar fold must match the row path exactly.
 */
class TestSqlTextMultiKeyGroup extends AnyFlatSpec with Matchers with SqlBatch:

  "two string keys" should "group with decimal sums and drop null keys" in {
    val tables: Map[String, Dataset[Row]] = Map(
      "t" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.nullableStrings(
            "a",
            Array("A", "A", "R", "R", "A", "X"),
            Array(true, true, true, true, false, true),
          ),
          WideInput.nullableStrings(
            "b",
            Array("F", "F", "O", "O", "F", "F"),
            Array(true, true, true, false, true, true),
          ),
          WideInput.decimals("amt", 12, 2, Array(100L, 200L, 300L, 400L, 500L, 600L)),
        ),
        2,
      ),
    )
    val (columnar, plain, _) = both(
      "select a, b, sum(amt) as total, count(*) as n from t group by a, b order by a, b",
      tables,
    )
    columnar.map(_.cells) shouldBe plain.map(_.cells)
    columnar.map(_.cells).map(_.lift(0)) shouldBe List(
      Some(com.ewoodbury.scarlet.core.Cell.Utf8("A")),
      Some(com.ewoodbury.scarlet.core.Cell.Utf8("R")),
      Some(com.ewoodbury.scarlet.core.Cell.Utf8("X")),
    )
  }

  "a string and an int key" should "group through the mixed fold" in {
    val tables: Map[String, Dataset[Row]] = Map(
      "t" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.strings("a", Array("A", "A", "B", "A")),
          WideInput.ints("n", Array(1, 1, 1, 2)),
          WideInput.ints("v", Array(10, 20, 30, 40)),
        ),
        1,
      ),
    )
    val (columnar, plain, _) = both(
      "select a, n, sum(v) as total from t group by a, n order by a, n",
      tables,
    )
    columnar.map(_.cells) shouldBe plain.map(_.cells)
    columnar.size shouldBe 3
  }
