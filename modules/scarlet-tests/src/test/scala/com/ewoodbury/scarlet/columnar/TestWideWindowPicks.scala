package com.ewoodbury.scarlet.columnar
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{
  ColumnLiteral,
  SortKey,
  WindowCall,
  WindowFn,
  WindowFrame,
}

/**
 * [[WideWindow.copyPicked]] materializes one LAG/LEAD result column from the picked row indexes.
 * The coverage-gap survey (2026-12-12) found the window tests exercise it only through Int32
 * sources. These drive [[WideWindow.rank]] directly and pin the long and double arms, the
 * out-of-range default literal, the null fill (a picked null source row stays null; a default only
 * replaces a row outside the partition), and Int/Long extremes.
 */
final class TestWideWindowPicks extends AnyFlatSpec with Matchers:

  private def run(value: Column, calls: WindowCall*): ColumnBatch =
    val length = value.length
    val keys = Int32Column.of(
      Array.tabulate(length)(identity),
      Validity.allValid(length),
      length,
    )
    val batch = new ColumnBatch(
      Vector(LogicalType.Int32, value.logicalType),
      Vector(keys, value),
      length,
    )
    WideWindow.rank(
      Seq(batch),
      Vector.empty[Int],
      Vector(SortKey(0, descending = false)),
      calls.toVector,
      WindowFrame.wholePartition,
    )

  private def columnOf(batch: ColumnBatch, ordinal: Int): Column =
    batch.columns.lift(ordinal).getOrElse(fail(s"no window column at $ordinal"))

  private def longPicks(batch: ColumnBatch, ordinal: Int): Seq[Option[Long]] =
    columnOf(batch, ordinal) match
      case column: Int64Column =>
        (0 until batch.length).map(row =>
          if column.isValid(row) then Some(column.values(row)) else None,
        )
      case other => fail(s"expected an Int64 window column, got $other")

  private def doublePicks(batch: ColumnBatch, ordinal: Int): Seq[Option[Double]] =
    columnOf(batch, ordinal) match
      case column: Float64Column =>
        (0 until batch.length).map(row =>
          if column.isValid(row) then Some(column.values(row)) else None,
        )
      case other => fail(s"expected a Float64 window column, got $other")

  private def intPicks(batch: ColumnBatch, ordinal: Int): Seq[Option[Int]] =
    columnOf(batch, ordinal) match
      case column: Int32Column =>
        (0 until batch.length).map(row =>
          if column.isValid(row) then Some(column.values(row)) else None,
        )
      case other => fail(s"expected an Int32 window column, got $other")

  "WideWindow" should "materialize lag and lead on a long column" in {
    val values = Int64Column.fromNullable(
      Seq(Some(Long.MinValue), Some(5L), Some(Long.MaxValue), None),
    )
    val lag = WindowCall(WindowFn.Lag(1, 1, Some(ColumnLiteral.Int64(-1L))), "prev")
    val lead = WindowCall(WindowFn.Lead(1, 1, Some(ColumnLiteral.Int64(-1L))), "next")

    val out = run(values, lag, lead)

    // Row 0 has no predecessor, row 3 no successor: the default fills both. The null source
    // value stays null when lead picks it; it never takes the default.
    longPicks(out, 2) shouldBe Seq(Some(-1L), Some(Long.MinValue), Some(5L), Some(Long.MaxValue))
    longPicks(out, 3) shouldBe Seq(Some(5L), Some(Long.MaxValue), None, Some(-1L))
  }

  it should "materialize lag and lead on a double column" in {
    val values = Float64Column.fromNullable(Seq(Some(0.5), None, Some(-2.25), Some(1.5)))
    val lag = WindowCall(WindowFn.Lag(1, 1, Some(ColumnLiteral.Float64(-9.0))), "prev")
    val lead = WindowCall(WindowFn.Lead(1, 2, Some(ColumnLiteral.Float64(-9.0))), "next")

    val out = run(values, lag, lead)

    doublePicks(out, 2) shouldBe Seq(Some(-9.0), Some(0.5), None, Some(-2.25))
    doublePicks(out, 3) shouldBe Seq(Some(-2.25), Some(1.5), Some(-9.0), Some(-9.0))
  }

  it should "pin Int extremes and a missing default as null fill" in {
    val values = Int32Column.fromNullable(Seq(Some(Int.MaxValue), Some(Int.MinValue), Some(0)))
    val lag = WindowCall(WindowFn.Lag(1, 1, None), "prev")
    val lead = WindowCall(WindowFn.Lead(1, 1, Some(ColumnLiteral.Int32(7))), "next")

    val out = run(values, lag, lead)

    // No default names a value, so the row outside the partition is null.
    intPicks(out, 2) shouldBe Seq(None, Some(Int.MaxValue), Some(Int.MinValue))
    intPicks(out, 3) shouldBe Seq(Some(Int.MinValue), Some(0), Some(7))
  }

  it should "copy binary and uuid lag values by contents, and fill only an out-of-range row" in {
    val present = Validity.pack(3, row => row != 1)
    val binary = BinaryColumn.of(Array(0, 3, 3, 5), Array[Byte](1, 2, 3, 9, 9), present, 3)
    val uuid = UuidColumn.of(Array(1L, 0L, 4L), Array(2L, 0L, 8L), present, 3)
    val binaryDefault = BinaryBytes(Array[Byte](7))
    val lagBinary =
      WindowCall(WindowFn.Lag(1, 1, Some(ColumnLiteral.Binary(binaryDefault))), "prev")
    val leadBinary =
      WindowCall(WindowFn.Lead(1, 1, Some(ColumnLiteral.Binary(binaryDefault))), "next")
    val lagUuid = WindowCall(WindowFn.Lag(1, 1, Some(ColumnLiteral.Uuid(9L, 9L))), "prev")

    val binaryOut = run(binary, lagBinary, leadBinary)
    binaryPicks(binaryOut, 2) shouldBe Seq(Some(Seq[Byte](7)), Some(Seq[Byte](1, 2, 3)), None)
    binaryPicks(binaryOut, 3) shouldBe Seq(None, Some(Seq[Byte](9, 9)), Some(Seq[Byte](7)))
    uuidPicks(run(uuid, lagUuid), 2) shouldBe Seq(Some((9L, 9L)), Some((1L, 2L)), None)
  }

  private def binaryPicks(batch: ColumnBatch, ordinal: Int): Seq[Option[Seq[Byte]]] =
    columnOf(batch, ordinal) match
      case column: BinaryColumn =>
        (0 until batch.length).map(row =>
          if column.isValid(row) then Some(column.value(row).toSeq) else None,
        )
      case other => fail(s"expected a binary window column, got $other")

  private def uuidPicks(batch: ColumnBatch, ordinal: Int): Seq[Option[(Long, Long)]] =
    columnOf(batch, ordinal) match
      case column: UuidColumn =>
        (0 until batch.length).map(row =>
          if column.isValid(row) then Some((column.msbs(row), column.lssbs(row))) else None,
        )
      case other => fail(s"expected a uuid window column, got $other")
