package com.ewoodbury.scarlet.columnar

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.internal.{
  ColumnLiteral,
  SortKey,
  WindowCall,
  WindowFn,
  WindowFrame,
}

/** Unboxed lag/lead copies and running sum/avg writers with nulls (584). */
final class TestWideWindowUnboxed584 extends AnyFlatSpec with Matchers:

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

  private def runPartitioned(
      part: Array[Int],
      value: Column,
      calls: WindowCall*,
  ): ColumnBatch =
    val length = value.length
    val batch = new ColumnBatch(
      Vector(LogicalType.Int32, value.logicalType),
      Vector(
        Int32Column.of(part, Validity.allValid(length), length),
        value,
      ),
      length,
    )
    WideWindow.rank(
      Seq(batch),
      Vector(0),
      Vector.empty[SortKey],
      calls.toVector,
      WindowFrame.wholePartition,
    )

  private def picks[T](batch: ColumnBatch, ordinal: Int)(read: (Column, Int) => T): Seq[T] =
    val column = batch.columns.lift(ordinal).getOrElse(fail(s"no column at $ordinal"))
    (0 until batch.length).map(row => read(column, row))

  "lag on a float32" should "fill the default out of range and keep a null pick null" in {
    val value = Float32Column.fromNullable(Seq(Some(1.5f), None, Some(3.5f)))
    val out = run(value, WindowCall(WindowFn.Lag(1, 1, Some(ColumnLiteral.Float32(0.5f))), "prev"))
    picks(out, 2) { (column, row) =>
      column match
        case floats: Float32Column =>
          if floats.isValid(row) then Some(floats.values(row)) else None
        case other => fail(s"expected Float32, got $other")
    } shouldBe Seq(Some(0.5f), Some(1.5f), None)
  }

  "lag on a bool" should "fill the default and keep a null pick null" in {
    val value = BoolColumn.fromNullable(Seq(Some(true), None, Some(false)))
    val out = run(value, WindowCall(WindowFn.Lag(1, 1, Some(ColumnLiteral.Bool(true))), "prev"))
    picks(out, 2) { (column, row) =>
      column match
        case bools: BoolColumn =>
          if bools.isValid(row) then Some(bools.values(row) == 1.toByte) else None
        case other => fail(s"expected Bool, got $other")
    } shouldBe Seq(Some(true), Some(true), None)
  }

  "lag on a string" should "pick dictionary entries and keep nulls null" in {
    val value = DictUtf8Column.fromNullable(Seq(Some("a"), None, Some("c")))
    val out = run(value, WindowCall(WindowFn.Lag(1, 1, Some(ColumnLiteral.Utf8("z"))), "prev"))
    picks(out, 2) { (column, row) =>
      column match
        case texts: DictUtf8Column =>
          if texts.isValid(row) then Some(texts.dictionary(texts.codes(row))) else None
        case other => fail(s"expected DictUtf8, got $other")
    } shouldBe Seq(Some("z"), Some("a"), None)
  }

  "lag on a decimal" should "keep precision and scale" in {
    val value = DecimalColumn.of(4, 2, Array(100L, 0L, 300L), Validity.pack(3, row => row != 1), 3)
    val out =
      run(value, WindowCall(WindowFn.Lag(1, 1, Some(ColumnLiteral.Decimal(4, 2, 50L))), "prev"))
    picks(out, 2) { (column, row) =>
      column match
        case decimals: DecimalColumn =>
          if decimals.isValid(row) then Some(decimals.values(row)) else None
        case other => fail(s"expected Decimal, got $other")
    } shouldBe Seq(Some(50L), Some(100L), None)
  }

  "running sum" should "skip nulls and be null over an all-null partition" in {
    val value = Int32Column.fromNullable(Seq(Some(1), None, Some(3), None, None))
    val out = runPartitioned(
      Array(1, 1, 1, 2, 2),
      value,
      WindowCall(WindowFn.Sum(1), "total"),
    )
    picks(out, 2) { (column, row) =>
      column match
        case longs: Int64Column =>
          if longs.isValid(row) then Some(longs.values(row)) else None
        case other => fail(s"expected Int64, got $other")
    } shouldBe Seq(Some(4L), Some(4L), Some(4L), None, None)
  }

  "running avg" should "average present values only" in {
    val value = Float64Column.fromNullable(Seq(Some(2.0), None, Some(4.0)))
    val out = runPartitioned(
      Array(1, 1, 1),
      value,
      WindowCall(WindowFn.Avg(1), "mean"),
    )
    picks(out, 2) { (column, row) =>
      column match
        case reals: Float64Column =>
          if reals.isValid(row) then Some(reals.values(row)) else None
        case other => fail(s"expected Float64, got $other")
    } shouldBe Seq(Some(3.0), Some(3.0), Some(3.0))
  }

  "running decimal avg" should "divide the exact sum by the present count" in {
    val value = DecimalColumn.of(4, 2, Array(100L, 0L, 300L), Validity.pack(3, row => row != 1), 3)
    val out = runPartitioned(
      Array(1, 1, 1),
      value,
      WindowCall(WindowFn.Avg(1), "mean"),
    )
    picks(out, 2) { (column, row) =>
      column match
        case reals: Float64Column =>
          if reals.isValid(row) then Some(reals.values(row)) else None
        case other => fail(s"expected Float64, got $other")
    } shouldBe Seq(Some(2.0), Some(2.0), Some(2.0))
  }
