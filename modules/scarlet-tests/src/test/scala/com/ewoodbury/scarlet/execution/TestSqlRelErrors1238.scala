package com.ewoodbury.scarlet.sql.internal

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.{ColumnExpr, Measure, WideInput}
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row, ScarletUserFailure}
import com.ewoodbury.scarlet.execution.SqlBatch

/**
 * Assignment 1238: the user-facing errors of the SQL binder's `SqlRel` steps reach the caller as
 * `ScarletUserFailure`, with the messages unchanged (including the `requirement failed: ` prefix
 * that `require` used to add). The binder's front end validates literals before `SqlRel` runs, so
 * no SQL statement reaches these checks: `SqlFinish` refuses a negative literal limit or offset
 * first, and `SqlGroup`/`SqlOrder` refuse duplicate or unsupported keys and sorts first. These
 * tests therefore call `SqlRel` directly — the closest available entry point — and assert the
 * exact class with `getClass`, not just the `IllegalArgumentException` superclass.
 */
class TestSqlRelErrors1238 extends AnyFlatSpec with Matchers with SqlBatch:

  private def rows: Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array(1, 2, 3)),
        WideInput.bools("flag", Array(true, false, true)),
        WideInput.doubles("x", Array(1.5, 2.5, 3.5)),
        WideInput.strings("g", Array("a", "b", "a")),
      ),
      1,
    )

  private def decimalRows: Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(WideInput.decimals("d", 4, 2, Array(150L))),
      1,
    )

  private def unknownRows: Dataset[Row] =
    DatasetPlans.fromIterable(
      Vector(Row(Vector(ColumnField("id", ColumnKind.Int32)), Vector(Cell.Int32(1)))),
      1,
    )

  private def expectUser(thrown: IllegalArgumentException, message: String): Unit =
    thrown.getClass shouldBe classOf[ScarletUserFailure]
    thrown.getMessage shouldBe message

  "SqlRel.limit" should "refuse a negative count as a user failure" in {
    val thrown = the[IllegalArgumentException] thrownBy SqlRel.limit(rows, -1)
    expectUser(thrown, "requirement failed: limit must not be negative")
  }

  it should "refuse a negative offset as a user failure" in {
    val thrown = the[IllegalArgumentException] thrownBy SqlRel.limit(rows, 1, -1)
    expectUser(thrown, "requirement failed: offset must not be negative")
  }

  "SqlRel.group" should "refuse duplicate keys as a user failure" in {
    val thrown = the[IllegalArgumentException] thrownBy
      SqlRel.group(rows, Vector(0, 0), Vector(Measure.Sum(0)))
    expectUser(thrown, "group keys must be different columns")
  }

  it should "refuse a key that does not group as a user failure" in {
    val thrown = the[IllegalArgumentException] thrownBy
      SqlRel.group(rows, Vector(1), Vector(Measure.Sum(0)))
    expectUser(
      thrown,
      "columns Vector(1) of Vector(Int32, Bool, Float64, Utf8) do not group",
    )
  }

  "SqlRel.sort" should "refuse an ordinal outside the width as a user failure" in {
    val thrown = the[IllegalArgumentException] thrownBy SqlRel.sort(rows, 99, descending = false)
    expectUser(thrown, "column 99 outside width 4")
  }

  it should "refuse a sort column of an unsortable kind as a user failure" in {
    val thrown =
      the[IllegalArgumentException] thrownBy SqlRel.sort(decimalRows, 0, descending = false)
    expectUser(thrown, "sort column d is Decimal(4,2)")
  }

  it should "refuse a sort without a wide schema as a user failure" in {
    val thrown =
      the[IllegalArgumentException] thrownBy SqlRel.sort(unknownRows, 0, descending = false)
    expectUser(thrown, "sort needs a wide schema")
  }

  "SqlRel.compute" should "refuse a computed column without known input columns as a user failure" in {
    val thrown = the[IllegalArgumentException] thrownBy
      SqlRel.compute(unknownRows, ColumnExpr.Add(0, 1), "e1")
    expectUser(thrown, "a computed column needs known input columns")
  }
