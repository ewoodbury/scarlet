package com.ewoodbury.scarlet.execution

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{WideColumns, WideInput}

/** The direct typed fill in `WidePack` must match the `WideInput.ofCells` result exactly. */
class TestWidePackCellBuffers_797 extends AnyFunSuite with Matchers:

  private val allKinds: Vector[ColumnField] = Vector(
    ColumnField("i32", ColumnKind.Int32),
    ColumnField("i64", ColumnKind.Int64),
    ColumnField("f64", ColumnKind.Float64),
    ColumnField("f32", ColumnKind.Float32),
    ColumnField("b", ColumnKind.Bool),
    ColumnField("s", ColumnKind.Utf8),
    ColumnField("dec", ColumnKind.Decimal(9, 2)),
    ColumnField("d", ColumnKind.Date),
    ColumnField("ts", ColumnKind.Timestamp),
    ColumnField("t", ColumnKind.Time),
    ColumnField("bin", ColumnKind.Binary),
    ColumnField("uuid", ColumnKind.Uuid),
  )

  private def allKindRows: Vector[Row] =
    val present = Row(
      allKinds,
      Vector(
        Cell.Int32(1),
        Cell.Int64(2L),
        Cell.Float64(2.5),
        Cell.Float32(1.5f),
        Cell.Bool(true),
        Cell.Utf8("one"),
        Cell.Decimal(9, 2, 12345),
        Cell.Date(19723),
        Cell.Timestamp(1700000000000000L),
        Cell.Time(3723000000L),
        Cell.Binary(BinaryBytes(Array(1, 2, 3))),
        Cell.Uuid(0x1111L, 0x2222L),
      ),
    )
    val allNull = Row(allKinds, Vector.fill(allKinds.size)(Cell.Null))
    val mixed = Row(
      allKinds,
      Vector(
        Cell.Int32(-3),
        Cell.Null,
        Cell.Float64(-0.5),
        Cell.Null,
        Cell.Bool(false),
        Cell.Utf8(""),
        Cell.Null,
        Cell.Date(-1),
        Cell.Null,
        Cell.Time(0L),
        Cell.Null,
        Cell.Uuid(-1L, 5L),
      ),
    )
    Vector(present, allNull, mixed)

  private def cellAt(row: Row, ordinal: Int): Cell =
    row.cells.lift(ordinal).getOrElse(throw new NoSuchElementException(s"column $ordinal"))

  private def viaOfCells(rows: Vector[Row], fields: Vector[ColumnField]): WideColumns =
    WideColumns(
      fields.zipWithIndex.map { (field, ordinal) =>
        WideInput.ofCells(field, rows.map(row => cellAt(row, ordinal)))
      },
    )

  test("all twelve kinds with nulls pack the same as ofCells, from Vector and Iterator") {
    val rows = allKindRows
    val fromVector = WidePack.toColumns(rows, allKinds)
    val fromIterator = WidePack.toColumns(rows.iterator, allKinds)
    val expected = viaOfCells(rows, allKinds)
    fromVector.fields shouldBe allKinds
    fromVector.length shouldBe rows.size
    fromVector.rows shouldBe rows
    fromIterator.rows shouldBe rows
    fromIterator.fields shouldBe allKinds
    fromVector.rows shouldBe expected.rows
    fromIterator.rows shouldBe expected.rows
  }

  test("an all-null column round-trips as nulls") {
    val fields = Vector(ColumnField("x", ColumnKind.Int32), ColumnField("s", ColumnKind.Utf8))
    val rows = Vector(
      Row(fields, Vector(Cell.Null, Cell.Null)),
      Row(fields, Vector(Cell.Null, Cell.Null)),
    )
    val packed = WidePack.toColumns(rows, fields)
    packed.rows shouldBe rows
    packed.rows shouldBe viaOfCells(rows, fields).rows
  }

  test("empty input keeps the schema and packs no rows") {
    val packed = WidePack.toColumns(Vector.empty, allKinds)
    packed.fields shouldBe allKinds
    packed.length shouldBe 0
    packed.rows shouldBe Vector.empty[Row]
    WidePack.toColumns(Vector.empty[Row].iterator, allKinds).rows shouldBe Vector.empty[Row]
    WidePack.packed(Vector.empty, allKinds).length shouldBe 0
  }

  test("duplicate column names pack under c$ordinal, through packed and columns") {
    val fields = Vector(
      ColumnField("x", ColumnKind.Int32),
      ColumnField("x", ColumnKind.Int64),
    )
    val rows = Vector(
      Row(fields, Vector(Cell.Int32(1), Cell.Int64(10L))),
      Row(fields, Vector(Cell.Null, Cell.Int64(20L))),
    )
    val packed = WidePack.packed(rows, fields)
    packed.fields.map(_.name) shouldBe Vector("c0", "c1")
    packed.rows.map(_.cells) shouldBe Vector(
      Vector(Cell.Int32(1), Cell.Int64(10L)),
      Vector(Cell.Null, Cell.Int64(20L)),
    )
    WidePack.columns(rows, fields).fields.map(_.name) shouldBe Vector("c0", "c1")
    WidePack.columns(rows, fields).rows.map(_.cells) shouldBe packed.rows.map(_.cells)
    WidePack.columns(rows, allKinds.take(2)).fields shouldBe allKinds.take(2)
  }

  test("a missing ordinal is a user failure from both overloads") {
    val fields = Vector(
      ColumnField("a", ColumnKind.Int32),
      ColumnField("b", ColumnKind.Int32),
    )
    val short = Row(Vector(ColumnField("a", ColumnKind.Int32)), Vector(Cell.Int32(1)))
    val fromVector = intercept[IllegalArgumentException] {
      val _ = WidePack.toColumns(Vector(short), fields)
    }
    fromVector shouldBe a[ScarletUserException]
    fromVector.getMessage shouldBe "column 1 outside width 1"
    val fromIterator = intercept[IllegalArgumentException] {
      val _ = WidePack.toColumns(Vector(short).iterator, fields)
    }
    fromIterator.getMessage shouldBe "column 1 outside width 1"
  }

  test("a cell of the wrong kind refuses with the field name and kind") {
    val fields = Vector(ColumnField("i32", ColumnKind.Int32))
    val thrown = intercept[IllegalArgumentException] {
      val _ = WidePack.toColumns(Vector(Row(fields, Vector(Cell.Int64(7L)))), fields)
    }
    thrown.getMessage shouldBe "i32 is Int64(7), expected Int32"
    val decimalFields = Vector(ColumnField("dec", ColumnKind.Decimal(9, 2)))
    val decimalThrown = intercept[IllegalArgumentException] {
      val _ = WidePack.toColumns(Vector(Row(decimalFields, Vector(Cell.Int64(7L)))), decimalFields)
    }
    decimalThrown.getMessage should include("dec is Int64(7), expected Decimal")
    val packedThrown = intercept[IllegalArgumentException] {
      val _ = WidePack.packed(Vector(Row(fields, Vector(Cell.Int64(7L)))), fields)
    }
    packedThrown.getMessage shouldBe "c0 is Int64(7), expected Int32"
  }
