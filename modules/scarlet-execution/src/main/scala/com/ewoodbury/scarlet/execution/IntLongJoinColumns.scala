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

  private final case class Shaped(
      place: Place,
      strategy: Strategy,
      leftOp: PhysicalOp,
      rightOp: PhysicalOp,
      buildSide: Option[PhysicalOp.BuildSide],
  )

  private type Shuffled =
    (Vector[ColumnBatch], Vector[ColumnBatch], Int, Int) => Vector[ColumnBatch]

  private type Broadcasted =
    (Vector[ColumnBatch], Vector[ColumnBatch], Int) => Vector[ColumnBatch]

  def accepts(plan: Plan[_], op: PhysicalOp): Boolean =
    kind(op).exists { (place, strategy) =>
      planInputs(place, plan).exists { (requested, _, _) =>
        strategyAccepts(strategy, requested)
      }
    }

  def decodes(op: PhysicalOp): Boolean = kind(op).isDefined

  def inner(
      plan: Plan[_],
      op: PhysicalOp,
      selectedPartition: Option[Int],
      preserveAbsence: Boolean,
      ordinals: Set[Int],
  ): Columns =
    require(selectedPartition.isEmpty, "a partition selector cannot run a join")
    val shaped = shape(op).getOrElse(
      throw new IllegalStateException("int-long join expected its lowered children"),
    )
    shaped.buildSide.foreach { side =>
      require(side == PhysicalOp.BuildSide.Right, "int-long broadcast builds the right side")
    }
    val (left, right) = planInputs(shaped.place, plan) match
      case Some((_, leftPlan, rightPlan)) => (leftPlan, rightPlan)
      case None =>
        throw new IllegalStateException("int-long join expected its lowered children")
    val parts = shaped.strategy match
      case Strategy.Hash =>
        shuffled(
          left,
          shaped.leftOp,
          right,
          shaped.rightOp,
          preserveAbsence,
          ordinals,
          hashKernel(shaped.place),
        )
      case Strategy.SortMerge =>
        shuffled(
          left,
          shaped.leftOp,
          right,
          shaped.rightOp,
          preserveAbsence,
          ordinals,
          sortKernel(shaped.place),
        )
      case Strategy.Broadcast =>
        broadcast(
          left,
          shaped.leftOp,
          right,
          shaped.rightOp,
          preserveAbsence,
          ordinals,
          broadcastKernel(shaped.place),
        )
    packed(parts, absent(shaped.place))

  /** The twelve int-long joins, without looking at the children. */
  private def kind(op: PhysicalOp): Option[(Place, Strategy)] = op match
    case _: PhysicalOp.IntLongHashJoin => Some((Place.Inner, Strategy.Hash))
    case _: PhysicalOp.IntLongHashLeftOuter => Some((Place.Left, Strategy.Hash))
    case _: PhysicalOp.IntLongHashRightOuter => Some((Place.Right, Strategy.Hash))
    case _: PhysicalOp.IntLongHashFullOuter => Some((Place.Full, Strategy.Hash))
    case _: PhysicalOp.IntLongBroadcastJoin => Some((Place.Inner, Strategy.Broadcast))
    case _: PhysicalOp.IntLongBroadcastLeftOuter => Some((Place.Left, Strategy.Broadcast))
    case _: PhysicalOp.IntLongBroadcastRightOuter => Some((Place.Right, Strategy.Broadcast))
    case _: PhysicalOp.IntLongBroadcastFullOuter => Some((Place.Full, Strategy.Broadcast))
    case _: PhysicalOp.IntLongSortMergeJoin => Some((Place.Inner, Strategy.SortMerge))
    case _: PhysicalOp.IntLongSortMergeLeftOuter => Some((Place.Left, Strategy.SortMerge))
    case _: PhysicalOp.IntLongSortMergeRightOuter => Some((Place.Right, Strategy.SortMerge))
    case _: PhysicalOp.IntLongSortMergeFullOuter => Some((Place.Full, Strategy.SortMerge))
    case _ => None

  private def strategyAccepts(
      strategy: Strategy,
      requested: Option[Plan.JoinStrategy],
  ): Boolean =
    strategy match
      case Strategy.Hash => JoinLowering.acceptsShuffleHash(requested)
      case Strategy.Broadcast => JoinLowering.acceptsBroadcast(requested)
      case Strategy.SortMerge => JoinLowering.acceptsSortMerge(requested)

  private def planInputs(
      place: Place,
      plan: Plan[_],
  ): Option[(Option[Plan.JoinStrategy], Plan[_], Plan[_])] =
    (place, plan) match
      case (Place.Inner, Plan.JoinOp(left, right, requested)) =>
        Some((requested, left, right))
      case (Place.Left, Plan.LeftOuterJoinOp(left, right, requested)) =>
        Some((requested, left, right))
      case (Place.Right, Plan.RightOuterJoinOp(left, right, requested)) =>
        Some((requested, left, right))
      case (Place.Full, Plan.FullOuterJoinOp(left, right, requested)) =>
        Some((requested, left, right))
      case _ => None

  /** Hash and sort-merge children are exchanges. Broadcast children are not. */
  private def shape(op: PhysicalOp): Option[Shaped] =
    import PhysicalOp.Exchange
    op match
      case PhysicalOp.IntLongHashJoin(Exchange(left), Exchange(right)) =>
        Some(Shaped(Place.Inner, Strategy.Hash, left, right, None))
      case PhysicalOp.IntLongHashLeftOuter(Exchange(left), Exchange(right)) =>
        Some(Shaped(Place.Left, Strategy.Hash, left, right, None))
      case PhysicalOp.IntLongHashRightOuter(Exchange(left), Exchange(right)) =>
        Some(Shaped(Place.Right, Strategy.Hash, left, right, None))
      case PhysicalOp.IntLongHashFullOuter(Exchange(left), Exchange(right)) =>
        Some(Shaped(Place.Full, Strategy.Hash, left, right, None))
      case PhysicalOp.IntLongBroadcastJoin(left, right, buildSide) =>
        Some(Shaped(Place.Inner, Strategy.Broadcast, left, right, Some(buildSide)))
      case PhysicalOp.IntLongBroadcastLeftOuter(left, right) =>
        Some(Shaped(Place.Left, Strategy.Broadcast, left, right, None))
      case PhysicalOp.IntLongBroadcastRightOuter(left, right) =>
        Some(Shaped(Place.Right, Strategy.Broadcast, left, right, None))
      case PhysicalOp.IntLongBroadcastFullOuter(left, right) =>
        Some(Shaped(Place.Full, Strategy.Broadcast, left, right, None))
      case PhysicalOp.IntLongSortMergeJoin(Exchange(left), Exchange(right)) =>
        Some(Shaped(Place.Inner, Strategy.SortMerge, left, right, None))
      case PhysicalOp.IntLongSortMergeLeftOuter(Exchange(left), Exchange(right)) =>
        Some(Shaped(Place.Left, Strategy.SortMerge, left, right, None))
      case PhysicalOp.IntLongSortMergeRightOuter(Exchange(left), Exchange(right)) =>
        Some(Shaped(Place.Right, Strategy.SortMerge, left, right, None))
      case PhysicalOp.IntLongSortMergeFullOuter(Exchange(left), Exchange(right)) =>
        Some(Shaped(Place.Full, Strategy.SortMerge, left, right, None))
      case _ => None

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
          ColumnarPlanner.takeChunks(
            limit,
            parts.iterator.map { batch => (remaining: Int) =>
              IntLongHashJoin.decode(batch, remaining)
            },
          )
        case Columns.Outer(parts, AbsentSide.Right) =>
          ColumnarPlanner.takeChunks(
            limit,
            parts.iterator.map { batch => (remaining: Int) =>
              IntLongHashOuter.decodeLeft(batch, remaining)
            },
          )
        case Columns.Outer(parts, AbsentSide.Left) =>
          ColumnarPlanner.takeChunks(
            limit,
            parts.iterator.map { batch => (remaining: Int) =>
              IntLongHashOuter.decodeRight(batch, remaining)
            },
          )
        case Columns.Outer(parts, AbsentSide.Both) =>
          ColumnarPlanner.takeChunks(
            limit,
            parts.iterator.map { batch => (remaining: Int) =>
              IntLongHashOuter.decodeFull(batch, remaining)
            },
          )
        case _ =>
          throw new IllegalStateException("int-long join expected triple or outer batches")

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
