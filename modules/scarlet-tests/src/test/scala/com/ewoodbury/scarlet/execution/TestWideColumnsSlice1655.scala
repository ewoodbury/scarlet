package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.Cell
import com.ewoodbury.scarlet.core.internal.{WideColumns, WideInput}

/** A full-range [[WideColumns.slice]] shares storage; a partial slice still copies. */
final class TestWideColumnsSlice1655 extends AnyFlatSpec with Matchers:

  private def columns(rows: Int): WideColumns =
    WideColumns(
      Vector(
        WideInput.ints("k", Array.tabulate(rows)(identity)),
        WideInput.longs("v", Array.tabulate(rows)(_.toLong * 10L)),
      ),
    )

  "a full-range slice" should "share the same WideColumns" in {
    val table = columns(8)
    table.slice(0, table.length) shouldBe theSameInstanceAs(table)
  }

  "a partial slice" should "copy rows and keep values" in {
    val table = columns(8)
    val part = table.slice(2, 5)
    part.length shouldBe 3
    part.rows.map(_.cells) shouldBe Vector(
      Vector(Cell.Int32(2), Cell.Int64(20L)),
      Vector(Cell.Int32(3), Cell.Int64(30L)),
      Vector(Cell.Int32(4), Cell.Int64(40L)),
    )
  }
