package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.*
import com.ewoodbury.scarlet.core.{Partition, Plan}

import ColumnarInterpreter.Columns

/**
 * Runs joins of two `(Int, Long)` sides.
 *
 * Hash and sort-merge children are exchanges. Broadcast children are the lowered sides. A null key
 * is dropped on an inner join. An outer join keeps a null key on the preserved side and marks the
 * missing partner absent. A null long stays a clear bit and is not absence. Decode does not use
 * the int-triple decoder. There is no spill.
 */
private[execution] object IntLongJoinColumns:

  private enum Place:
    case Inner, Left, Right, Full

  private enum Strategy:
    case Hash, Broadcast, SortMerge

  private type Shuffled =
    (Vector[ColumnBatch], Vector[ColumnBatch], Int, Int) => Vector[ColumnBatch]

  private type Broadcasted =
    (Vector[ColumnBatch], Vector[ColumnBatch], Int) => Vector[ColumnBatch]

  def decodes(op: PhysicalOp): Boolean = op match
    case PhysicalOp.TypedJoin(_, _, choice, _, _) =>
      JoinNode.route(choice) match
        case (_, _, JoinNode.Family.IntLong) => true
        case _ => false
    case _ => false

  def columns(
      place: JoinClass.Place,
      how: JoinNode.How,
      buildSide: Option[PhysicalOp.BuildSide],
      left: Plan[_],
      right: Plan[_],
      leftOp: PhysicalOp,
      rightOp: PhysicalOp,
      preserveAbsence: Boolean,
      ordinals: Set[Int],
  ): Columns =
    buildSide.foreach { side =>
      require(side == PhysicalOp.BuildSide.Right, "int-long broadcast builds the right side")
    }
    val local = place match
      case JoinClass.Place.Inner => Place.Inner
      case JoinClass.Place.Left => Place.Left
      case JoinClass.Place.Right => Place.Right
      case JoinClass.Place.Full => Place.Full
    val strategy = how match
      case JoinNode.How.Hash => Strategy.Hash
      case JoinNode.How.Broadcast => Strategy.Broadcast
      case JoinNode.How.SortMerge => Strategy.SortMerge
    val parts = strategy match
      case Strategy.Hash =>
        shuffled(left, leftOp, right, rightOp, preserveAbsence, ordinals, hashKernel(local))
      case Strategy.SortMerge =>
        shuffled(left, leftOp, right, rightOp, preserveAbsence, ordinals, sortKernel(local))
      case Strategy.Broadcast =>
        broadcast(left, leftOp, right, rightOp, preserveAbsence, ordinals, broadcastKernel(local))
    packed(parts, absent(local))

  private def hashKernel(place: Place): Shuffled = place match
    case Place.Inner => IntLongHashJoin.shuffled
    case Place.Left => IntLongHashOuter.hashLeft
    case Place.Right => IntLongHashOuter.hashRight
    case Place.Full => IntLongHashOuter.hashFull

  private def sortKernel(place: Place): Shuffled = place match
    case Place.Inner => IntLongSortMerge.inner
    case Place.Left => IntLongSortMerge.leftOuter
    case Place.Right => IntLongSortMerge.rightOuter
    case Place.Full => IntLongSortMerge.fullOuter

  private def broadcastKernel(place: Place): Broadcasted = place match
    case Place.Inner => IntLongBroadcast.inner
    case Place.Left => IntLongBroadcast.leftOuter
    case Place.Right => IntLongBroadcast.rightOuter
    case Place.Full => IntLongBroadcast.fullOuter

  /** Left outer marks the right value absent. Right outer marks the left value absent. */
  private def absent(place: Place): Option[AbsentSide] = place match
    case Place.Inner => None
    case Place.Left => Some(AbsentSide.Right)
    case Place.Right => Some(AbsentSide.Left)
    case Place.Full => Some(AbsentSide.Both)

  def partitions(columns: Columns): Seq[Partition[_]] = columns match
    case Columns.Triples(parts) =>
      parts.map(batch => Partition(IntLongHashJoin.decode(batch, batch.length)))
    case Columns.Outer(parts, AbsentSide.Right) =>
      parts.map(batch => Partition(IntLongHashOuter.decodeLeft(batch, batch.length)))
    case Columns.Outer(parts, AbsentSide.Left) =>
      parts.map(batch => Partition(IntLongHashOuter.decodeRight(batch, batch.length)))
    case Columns.Outer(parts, AbsentSide.Both) =>
      parts.map(batch => Partition(IntLongHashOuter.decodeFull(batch, batch.length)))
    case _ =>
      throw new IllegalStateException("int-long join expected triple or outer batches")

  def prefix(columns: Columns, limit: Int): Seq[Any] =
    if (limit <= 0) then Seq.empty[Any]
    else
      columns match
        case Columns.Triples(parts) =>
          prefixed(parts, limit, IntLongHashJoin.decode)
        case Columns.Outer(parts, AbsentSide.Right) =>
          prefixed(parts, limit, IntLongHashOuter.decodeLeft)
        case Columns.Outer(parts, AbsentSide.Left) =>
          prefixed(parts, limit, IntLongHashOuter.decodeRight)
        case Columns.Outer(parts, AbsentSide.Both) =>
          prefixed(parts, limit, IntLongHashOuter.decodeFull)
        case _ =>
          throw new IllegalStateException("int-long join expected triple or outer batches")

  private def prefixed[A](
      parts: Vector[ColumnBatch],
      limit: Int,
      read: (ColumnBatch, Int) => Seq[A],
  ): Seq[A] =
    ColumnarPlanner.takeChunks(
      limit,
      parts.iterator.map { batch => (remaining: Int) =>
        read(batch, remaining)
      },
    )

  private def shuffled(
      left: Plan[_],
      leftOp: PhysicalOp,
      right: Plan[_],
      rightOp: PhysicalOp,
      preserveAbsence: Boolean,
      ordinals: Set[Int],
      kernel: Shuffled,
  ): Vector[ColumnBatch] =
    kernel(
      pairs(left, leftOp, preserveAbsence, ordinals),
      pairs(right, rightOp, preserveAbsence, ordinals),
      ColumnarPlanner.shuffleWidth,
      ColumnarPlanner.parallelism,
    )

  private def broadcast(
      left: Plan[_],
      leftOp: PhysicalOp,
      right: Plan[_],
      rightOp: PhysicalOp,
      preserveAbsence: Boolean,
      ordinals: Set[Int],
      kernel: Broadcasted,
  ): Vector[ColumnBatch] =
    kernel(
      pairs(left, leftOp, preserveAbsence, ordinals),
      pairs(right, rightOp, preserveAbsence, ordinals),
      ColumnarPlanner.parallelism,
    )

  private def packed(parts: Vector[ColumnBatch], side: Option[AbsentSide]): Columns = side match
    case None => Columns.Triples(parts)
    case Some(absent) => Columns.Outer(parts, absent)

  private def pairs(
      plan: Plan[_],
      op: PhysicalOp,
      preserveAbsence: Boolean,
      ordinals: Set[Int],
  ): Vector[ColumnBatch] =
    ColumnarInterpreter.pairsOf(
      ColumnarInterpreter.interpretAt(
        plan,
        op,
        selectedPartition = None,
        preserveAbsence,
        ordinals,
      ),
    )
