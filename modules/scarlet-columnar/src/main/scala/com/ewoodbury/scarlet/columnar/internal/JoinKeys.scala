package com.ewoodbury.scarlet.columnar.internal

import com.ewoodbury.scarlet.core.ColumnKind
import com.ewoodbury.scarlet.core.internal.Reservation

/** The long column a [[LongHashJoin]] hashes for a [[WideJoin]] key. */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[columnar] object JoinKeys:

  /** Microseconds share the long hash. The view is read-only and is not the output column. */
  def long(batch: ColumnBatch, ordinal: Int, kind: ColumnKind): Int64Column =
    kind match
      case ColumnKind.Timestamp =>
        ColumnKernel.columnAt(batch, ordinal) match
          case stamps: TimestampColumn =>
            Int64Column.of(stamps.values, stamps.validity, stamps.length)
          case other =>
            throw new IllegalArgumentException(
              s"column $ordinal is ${other.logicalType}, expected Timestamp",
            )
      case ColumnKind.Time =>
        ColumnKernel.columnAt(batch, ordinal) match
          case times: TimeColumn => Int64Column.of(times.values, times.validity, times.length)
          case other =>
            throw new IllegalArgumentException(
              s"column $ordinal is ${other.logicalType}, expected Time",
            )
      case _ => ColumnHash.int64At(batch, ordinal)

  /**
   * An index over two int or long build keys in one long, or None when a value needs more than 32
   * bits or a key has another kind.
   */
  def packed(
      build: ColumnBatch,
      first: Int,
      second: Int,
      held: Reservation,
  ): Option[LongHashJoin.BuildOnce] =
    val narrow = fits(build, first) && fits(build, second)
    Option.when(narrow) {
      // An int key is widened first.
      val widened = Vector(first, second).map(ColumnKernel.columnAt(build, _)).count {
        case _: Int32Column => true
        case _ => false
      }
      held.add(build.length * 8L * (1L + widened))
      val keys = pairs(build, first, second)
      held.add(-build.length * 8L * widened)
      LongHashJoin.buildOnce(keys, held)
    }

  /** Both keys of each row in one long. A null or a value past 32 bits matches nothing: null. */
  def pairs(batch: ColumnBatch, first: Int, second: Int): Int64Column =
    val rows = batch.length
    val out = new Array[Long](rows)
    val (left, right) = (values(batch, first), values(batch, second))
    val (leftBits, rightBits) = (words(batch, first), words(batch, second))
    val whole = Validity.livePresent(leftBits, rows) && Validity.livePresent(rightBits, rows)
    var wide = 0L
    var row = 0
    while row < rows do
      val (a, b) = (left(row), right(row))
      wide |= (a ^ a.toInt) | (b ^ b.toInt)
      out(row) = (a << 32) | (b & 0xffffffffL)
      row += 1
    val validity =
      if whole && wide == 0L then Validity.allValid(rows)
      else
        Validity.pack(
          rows,
          row =>
            Validity.isSet(leftBits, row) && Validity.isSet(rightBits, row) &&
              left(row) == left(row).toInt && right(row) == right(row).toInt,
        )
    Int64Column.of(out, validity, rows)

  private def fits(batch: ColumnBatch, ordinal: Int): Boolean =
    ColumnKernel.columnAt(batch, ordinal) match
      case _: Int32Column => true
      case column: Int64Column =>
        var wide = 0L
        var row = 0
        while row < batch.length do
          val value = column.values(row)
          if Validity.isSet(column.validity.words, row) then wide |= value ^ value.toInt
          row += 1
        wide == 0L
      case _ => false

  private def words(batch: ColumnBatch, ordinal: Int): Array[Long] =
    ColumnKernel.columnAt(batch, ordinal).validity.words

  private def values(batch: ColumnBatch, ordinal: Int): Array[Long] =
    ColumnKernel.columnAt(batch, ordinal) match
      case column: Int64Column => column.values
      case column: Int32Column =>
        val out = new Array[Long](batch.length)
        var row = 0
        while row < out.length do
          out(row) = column.values(row).toLong
          row += 1
        out
      case other =>
        throw new IllegalArgumentException(s"join key is ${other.logicalType}, not int or long")
