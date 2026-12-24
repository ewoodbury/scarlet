package com.ewoodbury.scarlet.columnar
import org.scalatest.Assertions
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*

/** Batch accessors shared by the column-kernel suites. */
trait ColumnKernelFixture extends Matchers with Assertions:

  protected def single(column: Column): ColumnBatch =
    new ColumnBatch(Vector(column.logicalType), Vector(column), column.length)

  protected def utf8(batch: ColumnBatch): DictUtf8Column = utf8At(batch, 0)

  protected def int32(batch: ColumnBatch): Int32Column =
    at(batch, 0) match
      case column: Int32Column => column
      case other => fail(s"expected Int32, got $other")

  protected def long64(batch: ColumnBatch): Int64Column =
    at(batch, 0) match
      case column: Int64Column => column
      case other => fail(s"expected Int64, got $other")

  protected def nullableLongs(values: Array[Long], present: Array[Boolean]): ColumnBatch =
    val column =
      Int64Column.of(values, Validity.pack(values.length, row => present(row)), values.length)
    single(column)

  protected def sameLongBatch(left: ColumnBatch, right: ColumnBatch): Unit =
    left.length shouldBe right.length
    left.schema shouldBe right.schema
    long64(left).length shouldBe long64(right).length
    long64(left).values.toSeq shouldBe long64(right).values.toSeq
    long64(left).validity.capacity shouldBe long64(right).validity.capacity
    long64(left).validity.words.toSeq shouldBe long64(right).validity.words.toSeq

  protected def utf8At(batch: ColumnBatch, ordinal: Int): DictUtf8Column =
    at(batch, ordinal) match
      case column: DictUtf8Column => column
      case other => fail(s"expected Utf8Dict, got $other")

  protected def at(batch: ColumnBatch, ordinal: Int): Column =
    batch.columns.lift(ordinal).getOrElse(fail(s"missing column $ordinal"))

  protected def float64(batch: ColumnBatch): Float64Column =
    at(batch, 0) match
      case column: Float64Column => column
      case other => fail(s"expected Float64, got $other")

  protected def boolColumn(batch: ColumnBatch): BoolColumn =
    at(batch, 0) match
      case column: BoolColumn => column
      case other => fail(s"expected Bool, got $other")

  protected def int32At(batch: ColumnBatch, ordinal: Int): Int32Column =
    at(batch, ordinal) match
      case column: Int32Column => column
      case other => fail(s"expected Int32, got $other")

  protected def nullableInts(values: Array[Int], present: Array[Boolean]): ColumnBatch =
    val column =
      Int32Column.of(values, Validity.pack(values.length, row => present(row)), values.length)
    single(column)

  protected def nullableFloats(values: Array[Double], present: Array[Boolean]): ColumnBatch =
    val column =
      Float64Column.of(values, Validity.pack(values.length, row => present(row)), values.length)
    single(column)

  protected def nullableBools(values: Array[Byte], present: Array[Boolean]): ColumnBatch =
    val column =
      BoolColumn.of(values, Validity.pack(values.length, row => present(row)), values.length)
    single(column)

  protected def bits(value: Double): Long =
    java.lang.Double.doubleToRawLongBits(value)

  /** Every column is an Int32 column. One-column batches compare the same way. */
  protected def sameIntBatch(left: ColumnBatch, right: ColumnBatch): Unit =
    left.length shouldBe right.length
    left.schema shouldBe right.schema
    left.columns.length shouldBe right.columns.length
    left.columns.indices.foreach { ordinal =>
      val leftColumn = int32At(left, ordinal)
      val rightColumn = int32At(right, ordinal)
      leftColumn.length shouldBe rightColumn.length
      leftColumn.values.toSeq shouldBe rightColumn.values.toSeq
      leftColumn.validity.capacity shouldBe rightColumn.validity.capacity
      leftColumn.validity.words.toSeq shouldBe rightColumn.validity.words.toSeq
    }

  protected def sameFloatBatch(left: ColumnBatch, right: ColumnBatch): Unit =
    left.length shouldBe right.length
    left.schema shouldBe right.schema
    left.columns.indices.foreach { ordinal =>
      (at(left, ordinal), at(right, ordinal)) match
        case (leftColumn: Float64Column, rightColumn: Float64Column) =>
          leftColumn.length shouldBe rightColumn.length
          leftColumn.values.indices.foreach { row =>
            bits(leftColumn.values(row)) shouldBe bits(rightColumn.values(row))
          }
          leftColumn.validity.capacity shouldBe rightColumn.validity.capacity
          leftColumn.validity.words.toSeq shouldBe rightColumn.validity.words.toSeq
        case (leftColumn: Int32Column, rightColumn: Int32Column) =>
          leftColumn.values.toSeq shouldBe rightColumn.values.toSeq
          leftColumn.validity.words.toSeq shouldBe rightColumn.validity.words.toSeq
        case _ => fail(s"column $ordinal does not match")
    }

  protected def sameBoolBatch(left: ColumnBatch, right: ColumnBatch): Unit =
    left.length shouldBe right.length
    left.schema shouldBe right.schema
    left.columns.indices.foreach { ordinal =>
      (at(left, ordinal), at(right, ordinal)) match
        case (leftColumn: BoolColumn, rightColumn: BoolColumn) =>
          leftColumn.length shouldBe rightColumn.length
          leftColumn.values.toSeq shouldBe rightColumn.values.toSeq
          leftColumn.validity.capacity shouldBe rightColumn.validity.capacity
          leftColumn.validity.words.toSeq shouldBe rightColumn.validity.words.toSeq
        case (leftColumn: Int32Column, rightColumn: Int32Column) =>
          leftColumn.values.toSeq shouldBe rightColumn.values.toSeq
          leftColumn.validity.words.toSeq shouldBe rightColumn.validity.words.toSeq
        case _ => fail(s"column $ordinal does not match")
    }

  protected def sameUtf8Batch(left: ColumnBatch, right: ColumnBatch): Unit =
    left.length shouldBe right.length
    left.schema shouldBe right.schema
    utf8(left).length shouldBe utf8(right).length
    utf8(left).dictionary should be theSameInstanceAs utf8(right).dictionary
    utf8(left).codes.toSeq shouldBe utf8(right).codes.toSeq
    utf8(left).validity.capacity shouldBe utf8(right).validity.capacity
    utf8(left).validity.words.toSeq shouldBe utf8(right).validity.words.toSeq
