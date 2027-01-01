package com.ewoodbury.scarlet.columnar.internal

import com.ewoodbury.scarlet.core.internal.Reservation
import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind}

/**
 * The right side of a join, hashed once, for left batches that come one at a time. It is only read
 * after it is built, so several workers can probe it. The join is inner unless `outer`, which also
 * keeps the left rows that match nothing.
 *
 * A result has the left columns `leftOut` and then the right columns `rightOut`, by their ordinals
 * in the two inputs. Its rows are those of [[WideJoin.broadcastBatches]].
 */
@SuppressWarnings(
  Array("org.wartremover.warts.Var", "org.wartremover.warts.MutableDataStructures"),
)
private[scarlet] final class JoinProbe private (
    index: JoinIndex,
    build: ColumnBatch,
    kept: ColumnBatch,
    kind: ColumnKind,
    leftKey: Int,
    rightKey: Int,
    leftOut: Vector[Int],
    outer: Boolean,
):

  import JoinProbe.{MostRows, pick}

  private val most = JoinIndex.most(index).toLong

  /** The right side as it is kept. Results share its texts. */
  def held: ColumnBatch = build

  /**
   * `probe` in parts, each a first row and a length, that match at most `MostRows` rows, or that
   * are one row. A key that many rows of both sides have can otherwise give more rows than fit in
   * memory. Nearly always it is one part.
   */
  def parts(probe: ColumnBatch): Vector[(Int, Int)] =
    if most * probe.length <= MostRows then Vector((0, probe.length))
    else
      val counts = JoinIndex.counts(probe, index, leftKey, kind)
      val found = Vector.newBuilder[(Int, Int)]
      var first = 0
      var matched = 0L
      var row = 0
      while row < counts.length do
        if row > first && matched + counts(row) > MostRows then
          found += ((first, row - first))
          first = row
          matched = 0L
        matched += counts(row)
        row += 1
      found += ((first, counts.length - first))
      found.result()

  /** The joined rows of `probe`, which has at least one row. */
  def run(probe: ColumnBatch): ColumnBatch =
    if !outer then matched(probe, None)
    else
      val hit = new Array[Boolean](probe.length)
      val found = matched(probe, Some(hit))
      val lost = unmatched(probe, hit)
      if lost.length == 0 then found
      else if found.length == 0 then lost
      else ColumnBatches.concat(Vector(found, lost))

  /** The rows of `probe` that match, each with its partner. Sets `hit` for them. */
  def matched(probe: ColumnBatch, hit: Option[Array[Boolean]]): ColumnBatch =
    val (buildAt, probeAt, rows) =
      if build.length == 0 then (Array.emptyIntArray, Array.emptyIntArray, 0)
      else JoinIndex.matches(probe, index, build, leftKey, rightKey, kind)
    WideJoin
      .gather(pick(probe, leftOut), kept, buildAt, probeAt, rows, buildKey = -1, hit)

  /** The rows of `probe` that `hit` does not name, without a partner. */
  def unmatched(probe: ColumnBatch, hit: Array[Boolean]): ColumnBatch =
    WideJoin.preserve(pick(probe, leftOut), kept, -1, hit)

  /** False when `result` has columns of `probe` as they were, because every row matched once. */
  def copied(probe: ColumnBatch, result: ColumnBatch): Boolean =
    leftOut.headOption.forall { at =>
      !result.columns.headOption.exists(first => probe.columns.lift(at).exists(_ eq first))
    }

private[scarlet] object JoinProbe:

  /** The rows one result has at most, unless one left row alone matches more. */
  val MostRows: Long = 1L << 18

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
        // The copy counts itself while it is made.
        val whole = ColumnKernel.columnAt(ColumnBatches.concat(parts(at)), 0)
        parts(at) = Vector.empty
        whole
      }
      new ColumnBatch(columns.map(_.logicalType), columns, rows)

  /** Whether a key of this kind has an index that is kept from batch to batch. */
  def keeps(kind: ColumnKind): Boolean = kind match
    case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Date | ColumnKind.Timestamp |
        ColumnKind.Time | ColumnKind.Decimal(_, _) | ColumnKind.Utf8 =>
      true
    case _ => false

  /**
   * `others` are more pairs of keys that are equal in every row the caller will keep, or that
   * decide what matches when `exact`. `held` gets the bytes of everything the probe keeps. The
   * caller can let go of `right` after this.
   */
  def of(
      right: Seq[ColumnBatch],
      leftFields: Vector[ColumnField],
      rightFields: Vector[ColumnField],
      leftKey: Int,
      rightKey: Int,
      others: Vector[(Int, Int)],
      leftOut: Vector[Int],
      rightOut: Vector[Int],
      held: Reservation,
      outer: Boolean = false,
      exact: Boolean = false,
  ): JoinProbe =
    val kind = WideJoin.keyKind(leftFields, rightFields, leftKey, rightKey)
    // The other columns are not read, so they are not copied.
    val tested = JoinCodes.tested(others, leftFields, rightFields)
    if exact then JoinCodes.requireAll(others, tested)
    val read = (rightKey +: (tested.map(_._2) ++ rightOut)).distinct
    val build = gathered(right, read, read.flatMap(rightFields.lift), held)
    new JoinProbe(
      JoinIndex
        .of(build, 0, kind, tested.map((left, at) => (left, read.indexOf(at))), held, exact),
      build,
      pick(build, rightOut.map(read.indexOf(_))),
      kind,
      leftKey,
      0,
      leftOut,
      outer,
    )

  /** About what [[of]] takes for `rows` rows on top of their own columns. */
  def indexBytes(kind: ColumnKind, paired: Boolean, rows: Int): Long =
    if paired then JoinCodes.bytes(rows) + rows * 8L
    else
      kind match
        case ColumnKind.Int32 | ColumnKind.Date => HashJoin.retainedBuildBytes(rows)
        case ColumnKind.Utf8 => JoinCodes.bytes(rows)
        case _ => LongHashJoin.retainedBuildBytes(rows)
