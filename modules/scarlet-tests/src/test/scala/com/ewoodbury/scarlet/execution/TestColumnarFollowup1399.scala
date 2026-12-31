package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1399, steps 3-4: the owned time builder, plain-loop gathers for bool, text and binary
 * columns, and single-real-batch reuse past empty batches.
 */
class TestColumnarFollowup1399 extends AnyFlatSpec with Matchers:

  private def batch(columns: Vector[Column], schema: Vector[LogicalType]): ColumnBatch =
    new ColumnBatch(schema, columns, columns.headOption.map(_.length).getOrElse(0))

  private def cells(inputs: Vector[WideInput]): Vector[Vector[Cell]] =
    inputs.map(input =>
      (0 until input.toColumn.length).map(row => input.toColumn.cell(row)).toVector,
    )

  "time columns" should "gather across batches, skipping null placeholders" in {
    val first = TimeColumn.of(Array(0L, 999999999999L), Validity.pack(2, row => row == 0), 2)
    val second = TimeColumn.of(Array(43200000000L), Validity.allValid(1), 1)
    val field = ColumnField("t", ColumnKind.Time)
    ColumnSliceInputs
      .inputs(
        Seq(
          batch(Vector(first), Vector(LogicalType.Time)),
          batch(Vector(second), Vector(LogicalType.Time)),
        ),
        Vector(field),
      )
      .map(cells) shouldBe Some(
      Vector(Vector(Cell.Time(0L), Cell.Null, Cell.Time(43200000000L))),
    )
  }

  "ownedNullableTimes" should "refuse a present value outside the day" in {
    noException should be thrownBy
      WideInput.ownedNullableTimes("t", Array(0L), Array(true))
    an[IllegalArgumentException] should be thrownBy
      WideInput.ownedNullableTimes("t", Array(86400000000L), Array(true))
    // A null placeholder is not validated.
    noException should be thrownBy
      WideInput.ownedNullableTimes("t", Array(86400000000L), Array(false))
  }

  "ownedNullableTimes" should "take the caller's arrays without copying" in {
    val values = Array(0L)
    val input = WideInput.ownedNullableTimes("t", values, Array(true))
    values(0) = 3600000000L
    input.toColumn.cell(0) shouldBe Cell.Time(3600000000L)
  }

  "boolean columns" should "gather across batches with nulls" in {
    val first = BoolColumn.of(Array[Byte](1, 0), Validity.pack(2, row => row == 0), 2)
    val second = BoolColumn.of(Array[Byte](0, 1), Validity.allValid(2), 2)
    val field = ColumnField("b", ColumnKind.Bool)
    ColumnSliceInputs
      .inputs(
        Seq(
          batch(Vector(first), Vector(LogicalType.Bool)),
          batch(Vector(second), Vector(LogicalType.Bool)),
        ),
        Vector(field),
      )
      .map(cells) shouldBe Some(
      Vector(Vector(Cell.Bool(true), Cell.Null, Cell.Bool(false), Cell.Bool(true))),
    )
  }

  "dictionary strings" should "gather across batches with nulls at the boundary" in {
    val first = DictUtf8Column.of(
      Array("a", "b"),
      Array(0, 1),
      Validity.pack(2, row => row == 0),
      2,
    )
    val second = DictUtf8Column.of(Array("c"), Array(0, 0), Validity.allValid(2), 2)
    val field = ColumnField("s", ColumnKind.Utf8)
    ColumnSliceInputs
      .inputs(
        Seq(
          batch(Vector(first), Vector(LogicalType.Utf8Dict)),
          batch(Vector(second), Vector(LogicalType.Utf8Dict)),
        ),
        Vector(field),
      )
      .map(cells) shouldBe Some(
      Vector(Vector(Cell.Utf8("a"), Cell.Null, Cell.Utf8("c"), Cell.Utf8("c"))),
    )
  }

  "binary columns" should "gather across batches with nulls" in {
    val first = BinaryColumn.of(
      Array(0, 2, 2),
      Array[Byte](1, 2),
      Validity.pack(2, row => row == 0),
      2,
    )
    val second = BinaryColumn.of(Array(0, 1), Array[Byte](3), Validity.allValid(1), 1)
    val field = ColumnField("b", ColumnKind.Binary)
    ColumnSliceInputs
      .inputs(
        Seq(
          batch(Vector(first), Vector(LogicalType.Binary)),
          batch(Vector(second), Vector(LogicalType.Binary)),
        ),
        Vector(field),
      )
      .map(cells) shouldBe Some(
      Vector(
        Vector(
          Cell.Binary(BinaryBytes(Array[Byte](1, 2))),
          Cell.Null,
          Cell.Binary(BinaryBytes(Array[Byte](3))),
        ),
      ),
    )
  }

  "a single real batch plus empty batches" should "gather the real batch's values" in {
    val empty = Int32Column.of(Array.empty[Int], Validity.allValid(0), 0)
    val real = Int32Column.of(Array(7, 8), Validity.allValid(2), 2)
    val field = ColumnField("n", ColumnKind.Int32)
    ColumnSliceInputs
      .inputs(
        Seq(
          batch(Vector(empty), Vector(LogicalType.Int32)),
          batch(Vector(real), Vector(LogicalType.Int32)),
          batch(Vector(empty), Vector(LogicalType.Int32)),
        ),
        Vector(field),
      )
      .map(cells) shouldBe Some(Vector(Vector(Cell.Int32(7), Cell.Int32(8))))
  }
