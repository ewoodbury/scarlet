package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.{ColumnBatch, IntTopN, Selected, Selection}
import com.ewoodbury.scarlet.core.{IntPairArrays, Plan}

/**
 * Int-pair sort by value descending then key ascending.
 *
 * [[sort]] is the full order for collect. [[take]] is a bounded heap of `n` rows. An owned
 * int-pair scan, with or without an int-slot filter stack, heaps directly over those arrays and
 * does not encode them. One int-pair project, one [[PhysicalOp.MapKey]], one key or value filter
 * immediately above that map, or one int [[PhysicalOp.MapValue]], on a scan or a filter stack, has
 * no survivor index. [[FilterChain.selected]] returns `None`, interpret publishes those pairs, and
 * [[IntTopN]] orders the batches. One key or value filter immediately above that project keeps the
 * index when it names the projected rows, and [[IntTopN]] orders those rows. A null input key
 * stays null, is not passed to the key function, and orders as zero. A null value stays null, is
 * not passed to `mapValues`, and orders as zero. Any other child selects, then heaps, and uses the
 * full sort when `n` covers every live row. A null value or key orders as zero and stays null.
 * Ties keep input order.
 */
private[execution] object SortArms:

  def sort(
      source: Plan[_],
      child: PhysicalOp,
      ordinals: Set[Int],
  ): ColumnarInterpreter.Columns =
    ColumnarInterpreter.Columns.Pairs(sorted(source, child, ordinals))

  def take(
      source: Plan[_],
      child: PhysicalOp,
      ordinals: Set[Int],
      n: Int,
  ): Vector[ColumnBatch] =
    ownedTake(source, child, ordinals, n) match
      case Some(batch) => Vector(batch)
      case None => Vector(prefix(source, child, ordinals, n))

  /**
   * Take over a dense owned int-pair scan or an int-slot filter stack on it. A boxed partition, a
   * row predicate, a map, and a long or string sort return None and stay on the encoded heap.
   */
  private def ownedTake(
      source: Plan[_],
      child: PhysicalOp,
      ordinals: Set[Int],
      n: Int,
  ): Option[ColumnBatch] =
    if (!ordinals.contains(0) || !ordinals.contains(1)) then None
    else
      for
        parts <- owned(source, child)
        stack <- ownedSteps(source, child)
      yield IntTopN.takeOwned(parts, stack, n, ColumnarPlanner.parallelism)

  /** Fully present int pairs under the filter stack; one boxed partition returns None. */
  private def owned(
      plan: Plan[_],
      op: PhysicalOp,
  ): Option[Vector[(Array[Int], Array[Int])]] =
    PredicatePlan.childOf(plan, op) match
      case (Plan.Source(partitions, _), PhysicalOp.Scan(PhysicalOp.Kind.Pairs, _)) =>
        val found = partitions.map { partition =>
          partition.data match
            case pairs: IntPairArrays => Some((pairs.keys, pairs.values))
            case _ => None
        }
        if (found.forall(_.isDefined)) then Some(found.flatten.toVector) else None
      case _ => None

  /** Slot steps in source order, or Nil for a dense pair scan. */
  private def ownedSteps(
      plan: Plan[_],
      op: PhysicalOp,
  ): Option[List[Selection.Step]] =
    PredicatePlan.compile(plan, op) match
      case None =>
        (plan, op) match
          case (_: Plan.Source[_], PhysicalOp.Scan(PhysicalOp.Kind.Pairs, _)) => Some(Nil)
          case _ => None
      case Some(compiled) =>
        PredicatePlan.selectionSteps(compiled).flatMap { found =>
          if (found.nonEmpty && found.forall(ownedStep)) then Some(found.toList) else None
        }

  private def ownedStep(step: Selection.Step): Boolean = step match
    case Selection.Step.Int32(column, _) => column == 0 || column == 1
    case Selection.Step.Int64(_, _) | Selection.Step.Float64(_, _) | Selection.Step.Bool(_, _) |
        Selection.Step.Utf8(_, _) | Selection.Step.IntPair(_) | Selection.Step.LongPair(_) |
        Selection.Step.StringPair(_) | Selection.Step.IntTriple(_, _) =>
      false

  private def sorted(
      source: Plan[_],
      child: PhysicalOp,
      ordinals: Set[Int],
  ): Vector[ColumnBatch] =
    survivors(source, child, ordinals) match
      case Left(batches) => IntTopN.sortBatches(batches)
      case Right(selected) => IntTopN.sortSelected(selected)

  private def prefix(
      source: Plan[_],
      child: PhysicalOp,
      ordinals: Set[Int],
      n: Int,
  ): ColumnBatch =
    survivors(source, child, ordinals) match
      case Left(batches) => IntTopN.takeBatches(batches, n)
      case Right(selected) => IntTopN.takeSelected(selected, n)

  private def survivors(
      source: Plan[_],
      child: PhysicalOp,
      ordinals: Set[Int],
  ): Either[Vector[ColumnBatch], Vector[Selected]] =
    val selected = FilterChain.selected(
      source,
      child,
      selectedPartition = None,
      preserveAbsence = true,
      ordinals,
    )
    selected match
      case Some(parts) =>
        Right[Vector[ColumnBatch], Vector[Selected]](parts)
      case None =>
        Left[Vector[ColumnBatch], Vector[Selected]](
          pairBatches(
            ColumnarInterpreter.interpretAt(
              source,
              child,
              selectedPartition = None,
              preserveAbsence = true,
              ordinals,
            ),
          ),
        )

  private def pairBatches(columns: ColumnarInterpreter.Columns): Vector[ColumnBatch] =
    columns match
      case ColumnarInterpreter.Columns.Pairs(parts) => parts
      case other =>
        throw new IllegalStateException(s"int value-desc sort expected int pairs, got $other")
