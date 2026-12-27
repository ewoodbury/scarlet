package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.internal.Partition

import Executor.Columns

/**
 * Collect and `take` decode for a lowered batch.
 *
 * [[Executor]] keeps the route. This object only reads the columns the route already chose. A long
 * join decodes to `(Long, (Long, Long))` and a string join to `(String, (Int, Int))`.
 * [[RunAction.runLowered]] casts that sequence to the plan's element type.
 */
// Outer rows do not share one element type, so that decoder is Seq[Any].
@SuppressWarnings(Array("org.wartremover.warts.Any"))
private[execution] object ColumnDecode:

  def outer(batch: ColumnBatch, absent: AbsentSide, maxRows: Int): Seq[Any] =
    if (StringOuterDecode.isStringOuter(batch)) then
      StringOuterDecode.decode(batch, absent, maxRows)
    else LongOuterDecode.decode(batch, absent, maxRows)

  def partitions(
      columns: Columns,
      decodeInts: (ColumnBatch, Int) => Seq[Int],
      decodePairs: (ColumnBatch, Int) => Seq[(Int, Int)],
      decodeLongs: (ColumnBatch, Int) => Seq[Long],
      decodeTriples: (ColumnBatch, Int) => Seq[(Int, (Int, Int))],
      decodeFloats: (ColumnBatch, Int) => Seq[Double],
  ): Seq[Partition[?]] = columns match
    case Columns.Ints(parts) => decodeParts(parts)(batch => decodeInts(batch, batch.length))
    case Columns.Longs(parts) => decodeParts(parts)(batch => decodeLongs(batch, batch.length))
    case Columns.Floats(parts) => decodeParts(parts)(batch => decodeFloats(batch, batch.length))
    case Columns.Pairs(parts) => decodeParts(parts)(batch => decodePairs(batch, batch.length))
    case Columns.LongCounts(parts) => decodeParts(parts)(BatchCodec.decodeLongCounts)
    case Columns.CountSums(parts) =>
      decodeParts(parts)(batch => BatchCodec.decodeCountSums(batch, batch.length))
    case Columns.LongCountSums(parts) =>
      decodeParts(parts)(batch => BatchCodec.decodeLongCountSums(batch, batch.length))
    case Columns.StringCountSums(parts) =>
      decodeParts(parts)(batch => BatchCodec.decodeStringCountSums(batch, batch.length))
    case Columns.LongPairs(parts) => decodeParts(parts)(BatchCodec.decodeLongPairs)
    case Columns.Triples(parts) => decodeParts(parts)(batch => decodeTriples(batch, batch.length))
    case Columns.LongTriples(parts) =>
      decodeParts(parts)(BatchCodec.decodeLongTriplesPreservingAbsence)
    case Columns.Outer(parts, absent) =>
      decodeParts(parts)(batch => outer(batch, absent, batch.length))
    case Columns.Strings(parts) => decodeParts(parts)(BatchCodec.decodeStrings)
    case Columns.StringPairs(parts) => decodeParts(parts)(BatchCodec.decodeStringPairs)
    case Columns.StringTriples(parts) =>
      decodeParts(parts)(batch => BatchCodec.decodeStringJoinKeepingNulls(batch, batch.length))
    case Columns.Bools(parts) => decodeParts(parts)(BatchCodec.decodeBools)
    case Columns.GroupedInts(parts) => decodeParts(parts)(_.rows)
    case Columns.GroupedStrings(parts) => decodeParts(parts)(_.rows)
    case Columns.GroupedLongs(parts) => decodeParts(parts)(_.rows)
    case Columns.GroupedIntLongs(parts) => decodeParts(parts)(_.rows)

  private def decodeParts[A, B](
      parts: Seq[B],
  )(decode: B => Iterable[A]): Seq[Partition[A]] =
    parts.map(batch => Partition(decode(batch)))
