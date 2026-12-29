package com.ewoodbury.scarlet.columnar.internal

import com.ewoodbury.scarlet.core.internal.Reservation
import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind}

/**
 * The right side of an inner join, hashed once, for left batches that come one at a time. It is
 * only read after it is built, so several workers can probe it.
 *
 * A result has the left columns `leftOut` and then the right columns `rightOut`, by their ordinals
 * in the two inputs. Its rows are those of [[WideJoin.broadcastBatches]].
 */
private[scarlet] final class JoinProbe private (
    index: JoinIndex,
    build: ColumnBatch,
    kept: ColumnBatch,
    kind: ColumnKind,
    leftKey: Int,
    rightKey: Int,
    leftOut: Vector[Int],
):

  import JoinProbe.pick

  /** The right side as it is kept. Results share its texts. */
  def held: ColumnBatch = build

  /** The joined rows of `probe`, which has at least one row. */
  def run(probe: ColumnBatch): ColumnBatch =
    val (buildAt, probeAt, rows) =
      if build.length == 0 then (Array.emptyIntArray, Array.emptyIntArray, 0)
      else JoinIndex.matches(probe, index, build, leftKey, rightKey, kind)
    WideJoin
      .gather(pick(probe, leftOut), kept, buildAt, probeAt, rows, buildKey = -1, None)

  /** False when `result` has columns of `probe` as they were, because every row matched once. */
  def copied(probe: ColumnBatch, result: ColumnBatch): Boolean =
    leftOut.headOption.forall { at =>
      !result.columns.headOption.exists(first => probe.columns.lift(at).exists(_ eq first))
    }

private[scarlet] object JoinProbe:

  /** The columns at `ordinals`, which may be none of them. */
  private def pick(batch: ColumnBatch, ordinals: Vector[Int]): ColumnBatch =
    val columns = ordinals.map(ColumnKernel.columnAt(batch, _))
    new ColumnBatch(columns.map(_.logicalType), columns, batch.length)

  /**
   * The columns at `read` of all rows of `right`, in one batch. Columns are copied one at a time,
   * and the parts of each are let go before the next, so that only one of them is held twice.
   */
  private def gathered(
      right: Seq[ColumnBatch],
      read: Vector[Int],
      fields: Vector[ColumnField],
      held: Reservation,
  ): ColumnBatch =
    val live = right.filter(_.length > 0).toVector
    held.add(HeldBytes.of(live.iterator.map(pick(_, read))))
    if live.sizeIs < 2 then WideJoin.concat(live.map(pick(_, read)), fields, Vector.empty, -1)
    else
      val total = live.iterator.map(_.length.toLong).sum
      require(total <= Int.MaxValue.toLong, s"wide join has $total rows")
      val rows = total.toInt
      val parts = read.map(at => live.map(pick(_, Vector(at)))).toArray
      val columns = parts.indices.toVector.map { at =>
        val size = HeldBytes.of(parts(at).iterator)
        held.add(size)
        val whole = ColumnKernel.columnAt(ColumnBatches.concat(parts(at)), 0)
        parts(at) = Vector.empty
        held.add(-size)
        whole
      }
      new ColumnBatch(columns.map(_.logicalType), columns, rows)

  /** Whether a key of this kind has an index that is kept from batch to batch. */
  def keeps(kind: ColumnKind): Boolean = kind match
    case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Date | ColumnKind.Timestamp |
        ColumnKind.Time | ColumnKind.Decimal(_, _) =>
      true
    case _ => false

  /**
   * `second` is another pair of keys that match in every row the caller will keep. `held` gets the
   * bytes of everything the probe keeps. The caller can let go of `right` after this.
   */
  def of(
      right: Seq[ColumnBatch],
      leftFields: Vector[ColumnField],
      rightFields: Vector[ColumnField],
      leftKey: Int,
      rightKey: Int,
      second: Option[(Int, Int)],
      leftOut: Vector[Int],
      rightOut: Vector[Int],
      held: Reservation,
  ): JoinProbe =
    val kind = WideJoin.keyKind(leftFields, rightFields, leftKey, rightKey)
    // The other columns are not read, so they are not copied.
    val read = (rightKey +: (second.map(_._2).toVector ++ rightOut)).distinct
    val build = gathered(right, read, read.flatMap(rightFields.lift), held)
    new JoinProbe(
      JoinIndex.of(build, 0, kind, second.map((left, at) => (left, read.indexOf(at))), held),
      build,
      pick(build, rightOut.map(read.indexOf(_))),
      kind,
      leftKey,
      0,
      leftOut,
    )
