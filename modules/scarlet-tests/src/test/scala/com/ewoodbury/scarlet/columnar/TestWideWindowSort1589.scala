package com.ewoodbury.scarlet.columnar

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.internal.{SortKey, WindowCall, WindowFn, WindowFrame}

/**
 * Window input order across batches: Bool partitions, descending decimal keys with ties and nulls,
 * and ranks that restart at each partition.
 */
final class TestWideWindowSort1589 extends AnyFlatSpec with Matchers:

  private def rows(from: Int, until: Int): ColumnBatch =
    val ids = (from until until).toArray
    val decimals = Array(150L, 150L, 0L, 250L, 100L, 250L, 150L, 250L).slice(from, until)
    val decValidity = Array(true, true, false, true, true, true, true, true).slice(from, until)
    val flags = Array(1.toByte, 0.toByte, 1.toByte, 0.toByte, 0.toByte, 1.toByte, 0.toByte, 0.toByte)
      .slice(from, until)
    val flagValidity = Array(true, true, true, false, true, true, true, false).slice(from, until)
    val length = until - from
    new ColumnBatch(
      Vector(LogicalType.Int32, LogicalType.Decimal(9, 2), LogicalType.Bool),
      Vector(
        Int32Column(ids.toSeq),
        DecimalColumn.of(
          9,
          2,
          decimals,
          Validity.packed(decValidity),
          length,
        ),
        BoolColumn.of(flags, Validity.packed(flagValidity), length),
      ),
      length,
    )

  "window ordering" should "sort Bool partitions and descending decimals across batches" in {
    val calls = Vector(
      WindowCall(WindowFn.RowNumber, "rn"),
      WindowCall(WindowFn.Rank, "rk"),
      WindowCall(WindowFn.DenseRank, "dr"),
    )
    val out = WideWindow.rank(
      Seq(rows(0, 4), rows(4, 8)),
      Vector(2),
      Vector(SortKey(1, descending = true)),
      calls,
      WindowFrame.wholePartition,
    )

    def columnAt(ordinal: Int): Column =
      out.columns.lift(ordinal).getOrElse(fail(s"no column $ordinal"))

    def longs(ordinal: Int): IndexedSeq[Long] =
      columnAt(ordinal) match
        case ints: Int64Column => (0 until out.length).map(row => ints.values(row))
        case other => fail(s"expected Int64, got ${other.logicalType}")

    val ids = columnAt(0) match
      case ints: Int32Column => (0 until out.length).map(row => ints.values(row))
      case other => fail(s"expected Int32, got ${other.logicalType}")
    ids shouldBe IndexedSeq(1, 6, 4, 5, 0, 2, 3, 7)
    longs(3) shouldBe IndexedSeq(1L, 2L, 3L, 1L, 2L, 3L, 1L, 2L)
    longs(4) shouldBe IndexedSeq(1L, 1L, 3L, 1L, 2L, 3L, 1L, 1L)
    longs(5) shouldBe IndexedSeq(1L, 1L, 2L, 1L, 2L, 3L, 1L, 1L)
  }
