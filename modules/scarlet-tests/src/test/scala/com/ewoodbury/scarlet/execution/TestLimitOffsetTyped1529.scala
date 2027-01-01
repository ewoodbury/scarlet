package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.Row
import com.ewoodbury.scarlet.core.internal.WideInput

final class TestLimitOffsetTyped1529 extends AnyFlatSpec with Matchers with SqlBatch:

  private val t: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("k", Array(5, 3, 0, 1, 4, 2)),
      WideInput.ints("v", Array(50, 30, 0, 10, 40, 20)),
    ),
    2,
  )

  private def cells(ds: Dataset[Row]): List[Vector[com.ewoodbury.scarlet.core.Cell]] =
    ds.collect().toList.map(_.cells)

  "limitColumns with skip" should "drop the first rows" in {
    cells(t.limitColumns(2, 1)) shouldBe List(
      Vector(com.ewoodbury.scarlet.core.Cell.Int32(3), com.ewoodbury.scarlet.core.Cell.Int32(30)),
      Vector(com.ewoodbury.scarlet.core.Cell.Int32(0), com.ewoodbury.scarlet.core.Cell.Int32(0)),
    )
    cells(t.limitColumns(2, 4)) shouldBe List(
      Vector(com.ewoodbury.scarlet.core.Cell.Int32(4), com.ewoodbury.scarlet.core.Cell.Int32(40)),
      Vector(com.ewoodbury.scarlet.core.Cell.Int32(2), com.ewoodbury.scarlet.core.Cell.Int32(20)),
    )
    cells(t.limitColumns(0, 1)) shouldBe List.empty[Vector[com.ewoodbury.scarlet.core.Cell]]
    cells(t.limitColumns(2, 99)) shouldBe List.empty[Vector[com.ewoodbury.scarlet.core.Cell]]
  }

  "limitColumns on a wide scan" should "drop the first rows" in {
    cells(t.limitColumns(3, 2)) shouldBe List(
      Vector(com.ewoodbury.scarlet.core.Cell.Int32(0), com.ewoodbury.scarlet.core.Cell.Int32(0)),
      Vector(com.ewoodbury.scarlet.core.Cell.Int32(1), com.ewoodbury.scarlet.core.Cell.Int32(10)),
      Vector(com.ewoodbury.scarlet.core.Cell.Int32(4), com.ewoodbury.scarlet.core.Cell.Int32(40)),
    )
  }

end TestLimitOffsetTyped1529
