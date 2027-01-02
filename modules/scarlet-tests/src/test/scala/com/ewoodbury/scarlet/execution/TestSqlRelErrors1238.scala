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

  private def floatRows: Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(WideInput.floats("f", Array(1f, 2f, 3f))),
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

  it should "group a boolean key" in {
    val found = SqlRel
      .group(rows, Vector(1), Vector(Measure.Sum(0)))
      .collect()
      .toList
      .map(_.cells)
    val ordered = found.sortWith { (left, right) =>
      val leftFlag = left.lift(0) match
        case Some(Cell.Bool(flag)) => flag
        case _ => true
      val rightFlag = right.lift(0) match
        case Some(Cell.Bool(flag)) => flag
        case _ => true
      !leftFlag && rightFlag
    }
    ordered shouldBe List(
      Vector(Cell.Bool(false), Cell.Int64(1L), Cell.Int64(2L)),
      Vector(Cell.Bool(true), Cell.Int64(2L), Cell.Int64(4L)),
    )
  }

  "SqlRel.sort" should "refuse an ordinal outside the width as a user failure" in {
    val thrown = the[IllegalArgumentException] thrownBy SqlRel.sort(rows, 99, descending = false)
    expectUser(thrown, "column 99 outside width 4")
  }

  it should "refuse a sort column of an unsortable kind as a user failure" in {
    val thrown =
      the[IllegalArgumentException] thrownBy SqlRel.sort(floatRows, 0, descending = false)
    expectUser(thrown, "sort column f is Float32")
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
