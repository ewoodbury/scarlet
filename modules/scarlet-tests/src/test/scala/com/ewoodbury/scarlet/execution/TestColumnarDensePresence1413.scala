package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1413: the shared dense presence cache from PR #2041, brought onto current main
 * alongside the owned time builder, plain-loop gathers and linear `all` from #2046.
 */
class TestColumnarDensePresence1413 extends AnyFlatSpec with Matchers:

  private def batch(columns: Vector[Column], schema: Vector[LogicalType]): ColumnBatch =
    new ColumnBatch(schema, columns, columns.headOption.map(_.length).getOrElse(0))

  private def cells(inputs: Vector[WideInput]): Vector[Vector[Cell]] =
    inputs.map(input =>
      (0 until input.toColumn.length).map(row => input.toColumn.cell(row)).toVector,
    )

  private val intsField = ColumnField("n", ColumnKind.Int32)
  private val boolsField = ColumnField("b", ColumnKind.Bool)

  "PresenceCache.allTrue" should "share one array per length and miss on a new length" in {
    val cache = new ColumnSliceInputs.PresenceCache
    cache.allTrue(3) shouldBe cache.allTrue(3)
    cache.allTrue(3) should not be cache.allTrue(4)
    cache.allTrue(4) shouldBe cache.allTrue(4)
    cache.allTrue(3).length shouldBe 3
    cache.allTrue(0) shouldBe Array.emptyBooleanArray
  }

  "a shared cache" should "gather dense and nullable columns across batches of different lengths" in {
    val cache = new ColumnSliceInputs.PresenceCache
    val batches = Seq(
      batch(
        Vector(
          Int32Column.of(Array(1, 2), Validity.allValid(2), 2),
          BoolColumn.of(Array[Byte](1, 0), Validity.pack(2, row => row == 0), 2),
        ),
        Vector(LogicalType.Int32, LogicalType.Bool),
      ),
      batch(
        Vector(
          Int32Column.of(Array(3), Validity.allValid(1), 1),
          BoolColumn.of(Array[Byte](1), Validity.allValid(1), 1),
        ),
        Vector(LogicalType.Int32, LogicalType.Bool),
      ),
    )
    ColumnSliceInputs
      .inputs(batches, Vector(intsField, boolsField), cache, allowAbsence = false)
      .map(cells) shouldBe Some(
      Vector(
        Vector(Cell.Int32(1), Cell.Int32(2), Cell.Int32(3)),
        Vector(Cell.Bool(true), Cell.Null, Cell.Bool(true)),
      ),
    )
    // Reusing the same cache at a different total length still gathers correctly.
    val single = batch(
      Vector(Int32Column.of(Array(9), Validity.allValid(1), 1)),
      Vector(LogicalType.Int32),
    )
    ColumnSliceInputs
      .inputs(Seq(single), Vector(intsField), cache, allowAbsence = false)
      .map(cells) shouldBe Some(
      Vector(Vector(Cell.Int32(9))),
    )
    ColumnSliceInputs
      .inputs(batches, Vector(intsField, boolsField), cache, allowAbsence = false)
      .map(cells) shouldBe Some(
      Vector(
        Vector(Cell.Int32(1), Cell.Int32(2), Cell.Int32(3)),
        Vector(Cell.Bool(true), Cell.Null, Cell.Bool(true)),
      ),
    )
  }

  "a shared cache" should "reuse a single real batch past empty batches" in {
    val cache = new ColumnSliceInputs.PresenceCache
    val empty = batch(
      Vector(Int32Column.of(Array.empty[Int], Validity.allValid(0), 0)),
      Vector(LogicalType.Int32),
    )
    val real = batch(
      Vector(Int32Column.of(Array(7, 8), Validity.allValid(2), 2)),
      Vector(LogicalType.Int32),
    )
    ColumnSliceInputs
      .inputs(Seq(empty, real, empty), Vector(intsField), cache, allowAbsence = false)
      .map(cells) shouldBe Some(Vector(Vector(Cell.Int32(7), Cell.Int32(8))))
  }
