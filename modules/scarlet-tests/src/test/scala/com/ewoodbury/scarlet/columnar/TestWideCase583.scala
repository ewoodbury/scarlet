package com.ewoodbury.scarlet.columnar

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{ColumnExpr, WideColumns, WideInput}
import com.ewoodbury.scarlet.support.Check

/** Searched CASE: dense all-present path and sparse null handling (583). */
class TestWideCase583 extends AnyFlatSpec with Matchers:

  "an int case" should "pick the chosen arm on dense input" in {
    val rows = computed(
      WideColumns(
        Vector(
          WideInput.bools("flag", Array(true, false, true)),
          WideInput.ints("then", Array(10, 20, 30)),
          WideInput.ints("else", Array(1, 2, 3)),
        ),
      ),
      ColumnExpr.Case(0, Some(1), Some(2)),
      "picked",
    )
    rows.map(row => Check.last(row.cells)) shouldBe Vector(
      Cell.Int32(10),
      Cell.Int32(2),
      Cell.Int32(30),
    )
  }

  it should "write null for a null condition or a null chosen arm" in {
    val rows = computed(
      WideColumns(
        Vector(
          WideInput.nullableBools("flag", Array(true, false, true), Array(true, true, false)),
          WideInput.nullableInts("then", Array(10, 0, 30), Array(true, true, false)),
          WideInput.ints("else", Array(1, 2, 3)),
        ),
      ),
      ColumnExpr.Case(0, Some(1), Some(2)),
      "picked",
    )
    rows.map(row => Check.last(row.cells)) shouldBe Vector(
      Cell.Int32(10),
      Cell.Int32(2),
      Cell.Null,
    )
  }

  "a text case" should "pick dictionary entries on dense input" in {
    val rows = computed(
      WideColumns(
        Vector(
          WideInput.bools("flag", Array(true, false)),
          WideInput.strings("then", Array("x", "y")),
          WideInput.strings("else", Array("p", "q")),
        ),
      ),
      ColumnExpr.Case(0, Some(1), Some(2)),
      "picked",
    )
    rows.map(row => Check.last(row.cells)) shouldBe Vector(Cell.Utf8("x"), Cell.Utf8("q"))
  }

  "a uuid case" should "pick both halves" in {
    val rows = computed(
      WideColumns(
        Vector(
          WideInput.bools("flag", Array(false, true)),
          WideInput.uuids("then", Array(1L, 2L), Array(3L, 4L)),
          WideInput.uuids("else", Array(5L, 6L), Array(7L, 8L)),
        ),
      ),
      ColumnExpr.Case(0, Some(1), Some(2)),
      "picked",
    )
    rows.map(row => Check.last(row.cells)) shouldBe Vector(Cell.Uuid(5L, 7L), Cell.Uuid(2L, 4L))
  }

  "a decimal case" should "keep precision and scale" in {
    val rows = computed(
      WideColumns(
        Vector(
          WideInput.bools("flag", Array(true, false)),
          WideInput.decimals("then", 4, 2, Array(100L, 200L)),
          WideInput.decimals("else", 4, 2, Array(300L, 400L)),
        ),
      ),
      ColumnExpr.Case(0, Some(1), Some(2)),
      "picked",
    )
    rows.map(row => Check.last(row.cells)) shouldBe Vector(
      Cell.Decimal(4, 2, 100L),
      Cell.Decimal(4, 2, 400L),
    )
  }

  "a binary case" should "copy the chosen bytes and keep nulls null" in {
    val rows = computed(
      WideColumns(
        Vector(
          WideInput.nullableBools("flag", Array(true, false), Array(true, false)),
          WideInput.binaries("then", Array(BinaryBytes(Array[Byte](1)), BinaryBytes(Array[Byte](2)))),
          WideInput.binaries("else", Array(BinaryBytes(Array[Byte](3)), BinaryBytes(Array[Byte](4)))),
        ),
      ),
      ColumnExpr.Case(0, Some(1), Some(2)),
      "picked",
    )
    rows.map(row => Check.last(row.cells)) shouldBe Vector(
      Cell.Binary(BinaryBytes(Array[Byte](1))),
      Cell.Null,
    )
  }

  private def computed(table: WideColumns, expr: ColumnExpr, name: String): Vector[Row] =
    val (fields, batch) = WideExpr.append(WideBatch.encode(table), table.fields, expr, name)
    WideBatch.decode(batch, fields)
