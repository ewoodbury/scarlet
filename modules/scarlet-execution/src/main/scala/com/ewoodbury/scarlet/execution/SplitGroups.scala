package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind}
import com.ewoodbury.scarlet.core.internal.Partition
import com.ewoodbury.scarlet.execution.Executor.Piece
import com.ewoodbury.scarlet.execution.WideColumnExchange.ColumnSlice

/**
 * A few finished groups that are split into `length` partitions when the partitions are first
 * read. `whole` holds all the groups, led by their `keys` key columns. A sort by every key gives
 * the same rows from `whole`, and then nothing is split.
 */
@SuppressWarnings(Array("org.wartremover.warts.SeqApply"))
private[execution] final class SplitGroups(
    private val whole: ColumnSlice,
    keys: Int,
    val length: Int,
    split: () => Vector[Partition[ColumnSlice]],
) extends IndexedSeq[Partition[ColumnSlice]]:

  private lazy val parts: Vector[Partition[ColumnSlice]] = split()

  def apply(at: Int): Partition[ColumnSlice] = parts(at)

  override def iterator: Iterator[Partition[ColumnSlice]] = parts.iterator

  /** The same groups with other column names. */
  def named(fields: Vector[ColumnField]): SplitGroups =
    new SplitGroups(
      whole.copy(fields = fields),
      keys,
      length,
      () =>
        parts.map(part =>
          Partition(WideColumnExchange.slicesOf(part).map(_.copy(fields = fields))),
        ),
    )

  /**
   * True when `pieces` start with a sort in which no two groups are equal. The split decides the
   * order of equal rows, so it can only be left out when there are none. Floats are not taken,
   * since a sort may hold two of them equal that a group tells apart.
   */
  private def ordered(pieces: Vector[Piece]): Boolean =
    val sorted = pieces match
      case Piece.Sort(by) +: _ => by.map(key => Option(key.ordinal))
      case Piece.Top(by, _) +: _ => by.map(key => Option(key.ordinal))
      case Piece.Narrow(steps) +: Piece.Sort(by) +: _ =>
        TopFirst.sources(steps, by, whole.fields.size)
      case Piece.Narrow(steps) +: Piece.Top(by, _) +: _ =>
        TopFirst.sources(steps, by, whole.fields.size)
      case _ => Vector.empty[Option[Int]]
    sorted.nonEmpty && (0 until keys).forall { key =>
      sorted.contains(Some(key)) && whole.fields.lift(key).exists { field =>
        field.kind match
          case ColumnKind.Float32 | ColumnKind.Float64 => false
          case _ => true
      }
    }

private[execution] object SplitGroups:

  /** `parts`, or their groups in one partition when `pieces` give the same rows from that. */
  def forPieces(
      parts: Seq[Partition[ColumnSlice]],
      pieces: Vector[Piece],
  ): Seq[Partition[ColumnSlice]] = parts match
    case groups: SplitGroups if groups.ordered(pieces) => Vector(Partition(Seq(groups.whole)))
    case _ => parts
