package com.ewoodbury.scarlet.columnar

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{ColumnExpr, WideColumns, WideInput}
import com.ewoodbury.scarlet.support.Check

/**
 * SQL three-valued logic for `AND`, `OR`, and `NOT`.
 *
 * The batch path returns the expected cells. False decides `AND`. True decides `OR`. `NOT` of null
 * stays null. A null case condition stays null, so the else arm is not chosen.
 */
class TestWideLogic extends AnyFlatSpec with Matchers:

  "or" should "be true when one side is true and the other is null" in {
    val rows = computed(
      flags(
        Array(true, false),
        Array(true, false),
        Array(false, true),
        Array(false, true),
      ),
      ColumnExpr.Or(0, 1),
      "or",
    )
    cells(rows) shouldBe Vector(Cell.Bool(true), Cell.Bool(true))
  }

  "and" should "be false when one side is false and the other is null" in {
    val rows = computed(
      flags(
        Array(false, true),
        Array(true, false),
        Array(true, false),
        Array(false, true),
      ),
      ColumnExpr.And(0, 1),
      "and",
    )
    cells(rows) shouldBe Vector(Cell.Bool(false), Cell.Bool(false))
  }

  "and" should "stay null when one side is null and the other is true" in {
    val rows = computed(
      flags(
        Array(false, true, false),
        Array(false, true, false),
        Array(true, false, false),
        Array(true, false, false),
      ),
      ColumnExpr.And(0, 1),
      "and",
    )
    cells(rows) shouldBe Vector(Cell.Null, Cell.Null, Cell.Null)
  }

  "or" should "stay null when one side is null and the other is false" in {
    val rows = computed(
      flags(
        Array(true, false, false),
        Array(false, true, false),
        Array(false, true, false),
        Array(true, false, false),
      ),
      ColumnExpr.Or(0, 1),
      "or",
    )
    cells(rows) shouldBe Vector(Cell.Null, Cell.Null, Cell.Null)
  }

  "not" should "stay null when its input is null" in {
    val rows = computed(
      WideColumns(
        Vector(
          WideInput.nullableBools("a", Array(true, true, false), Array(false, true, true)),
        ),
      ),
      ColumnExpr.Not(0),
      "not",
    )
    cells(rows) shouldBe Vector(Cell.Null, Cell.Bool(false), Cell.Bool(true))
  }

  "a searched case" should "read the then arm only when the or condition is true" in {
    val rows = fold(
      arms,
      Vector(
        (ColumnExpr.Or(0, 1), "pred"),
        (ColumnExpr.Case(4, Some(2), Some(3)), "arm"),
      ),
    )
    cells(rows) shouldBe Vector(Cell.Int32(7), Cell.Null, Cell.Null)
  }

  "a searched case" should "read the else arm when the and condition is false" in {
    val rows = fold(
      arms,
      Vector(
        (ColumnExpr.And(0, 1), "pred"),
        (ColumnExpr.Case(4, Some(2), Some(3)), "arm"),
      ),
    )
    cells(rows) shouldBe Vector(Cell.Null, Cell.Int32(9), Cell.Int32(9))
  }

  "a searched case" should "stay null when the condition column is null" in {
    val rows = computed(
      WideColumns(
        Vector(
          WideInput.nullableBools("c", Array(false), Array(false)),
          WideInput.ints("t", Array(7)),
          WideInput.ints("e", Array(9)),
        ),
      ),
      ColumnExpr.Case(0, Some(1), Some(2)),
      "arm",
    )
    cells(rows) shouldBe Vector(Cell.Null)
  }

  /**
   * True or null, false or null, and null or false. Then is 7 and else is 9, so a null condition
   * cannot hide behind a null arm.
   */
  private def arms: WideColumns =
    WideColumns(
      Vector(
        WideInput.nullableBools("a", Array(true, false, false), Array(true, true, false)),
        WideInput.nullableBools("b", Array(false, false, false), Array(false, false, true)),
        WideInput.ints("t", Array(7, 7, 7)),
        WideInput.ints("e", Array(9, 9, 9)),
      ),
    )

  private def flags(
      left: Array[Boolean],
      leftPresent: Array[Boolean],
      right: Array[Boolean],
      rightPresent: Array[Boolean],
  ): WideColumns =
    WideColumns(
      Vector(
        WideInput.nullableBools("a", left, leftPresent),
        WideInput.nullableBools("b", right, rightPresent),
      ),
    )

  private def cells(rows: Vector[Row]): Vector[Cell] =
    rows.map(row => Check.last(row.cells))

  private def computed(table: WideColumns, expr: ColumnExpr, name: String): Vector[Row] =
    fold(table, Vector((expr, name)))

  private def fold(table: WideColumns, steps: Vector[(ColumnExpr, String)]): Vector[Row] =
    val encoded = steps.foldLeft((table.fields, WideBatch.encode(table))) { (state, step) =>
      WideExpr.append(state._2, state._1, step._1, step._2)
    }
    val rows = WideBatch.decode(encoded._2, encoded._1)
    val field = Check.last(Check.first(rows).fields)
    rows.foreach(row => Check.last(row.fields) shouldBe field)
    field.kind match
      case ColumnKind.Bool | ColumnKind.Int32 => ()
      case other => fail(s"unexpected kind $other")
    rows
