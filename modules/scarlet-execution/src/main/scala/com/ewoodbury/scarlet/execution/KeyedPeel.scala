package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.internal.{ColumnBatch, ColumnarFallback, Selected, Selection}

/**
 * One keyed aggregate arm's input: the plan and operator, the take selector, the scan demand, and
 * the morsel shape. Every count, reduce, and count-sum arm reads the same eight values.
 */
private[execution] final case class KeyedIn(
    child: PhysicalOp,
    selectedPartition: Option[Int],
    preserveAbsence: Boolean,
    ordinals: Set[Int],
    width: Int,
    workers: Int,
    batchSize: Int,
):

  /** The slot-filter survivors under the child, as [[FilterChain.selected]] reads them. */
  def select: Option[Vector[Selected]] =
    FilterChain.selected(child, selectedPartition, preserveAbsence, ordinals)

  /** The child's columns, as [[RunColumns.interpretAt]] writes them. */
  def interpret: Executor.Columns =
    RunColumns.interpretAt(child, selectedPartition, preserveAbsence, ordinals)

private[execution] object KeyedIn:

  /** The arm input with the active query's shuffle width, parallelism, and batch size. */
  def at(
      child: PhysicalOp,
      selectedPartition: Option[Int],
      preserveAbsence: Boolean,
      ordinals: Set[Int],
  ): KeyedIn =
    val width = PhysicalPlanner.shuffleWidth
    val workers = PhysicalPlanner.parallelism
    KeyedIn(
      child,
      selectedPartition,
      preserveAbsence,
      ordinals,
      width,
      workers,
      PhysicalPlanner.batchSize,
    )

/**
 * Questions a keyed aggregate asks before it picks a kernel.
 *
 * Count, reduce, and count-sum ask the same questions of a projected pair: one key or value slot,
 * a second map under the project, and whether the child is long pairs or int pairs. Count and
 * count-sum also ask whether a map sits under the filters, and whether a sorted batch hides a null
 * key. The kernel that runs after the answer stays in the arm.
 */
private[execution] object KeyedPeel:

  /** One int key or value. A row step and a second slot are `None`. */
  def oneIntSlot(child: PhysicalOp): Option[Selection.Step] =
    PredicatePlan.compile(child).flatMap { compiled =>
      PredicatePlan.selectionSteps(compiled) match
        case Some(Vector(step @ Selection.Step.Int32(column, _))) if column == 0 || column == 1 =>
          Some(step)
        case _ => None
    }

  /** One long key or value. A row step and a second slot are `None`. */
  def oneLongSlot(child: PhysicalOp): Option[Selection.Step] =
    PredicatePlan.compile(child).flatMap { compiled =>
      PredicatePlan.selectionSteps(compiled) match
        case Some(Vector(step @ Selection.Step.Int64(column, _))) if column == 0 || column == 1 =>
          Some(step)
        case _ => None
    }

  /** One string key or int value. A row step and a second slot are `None`. */
  def oneStringSlot(child: PhysicalOp): Option[Selection.Step] =
    PredicatePlan.compile(child).flatMap { compiled =>
      PredicatePlan.selectionSteps(compiled) match
        case Some(Vector(step @ Selection.Step.Utf8(0, _))) => Some(step)
        case Some(Vector(step @ Selection.Step.Int32(1, _))) => Some(step)
        case _ => None
    }

  /** The operator under one key or value slot filter. */
  def underSlot(child: PhysicalOp): Option[PhysicalOp] =
    child match
      case PhysicalOp.Filter(op, PhysicalOp.Slot.Key | PhysicalOp.Slot.Value, _) => Some(op)
      case _ => None

  /** The int-pair project under one key or value slot, with its mapper. */
  def intProjectUnderSlot(child: PhysicalOp): Option[(PhysicalOp, AnyRef)] =
    underSlot(child).collect {
      case PhysicalOp.Project(under, fn) if intPairs(child) => (under, fn)
    }

  /** The long-pair project under one key or value slot, with its mapper. */
  def longProjectUnderSlot(child: PhysicalOp): Option[(PhysicalOp, AnyRef)] =
    underSlot(child).collect {
      case PhysicalOp.Project(under, fn) if longPairs(child) => (under, fn)
    }

  /** The string-pair project under one key or value slot, with its mapper. */
  def stringProjectUnderSlot(child: PhysicalOp): Option[(PhysicalOp, AnyRef)] =
    underSlot(child).collect {
      case project @ PhysicalOp.Project(under, fn) if StringPairSlot.oneProject(project) =>
        (under, fn)
    }

  /**
   * One slot above one matched project or map, and no second map under it. The slot check runs
   * only after that match.
   */
  private def above[F](
      project: Option[(PhysicalOp, F)],
      slot: => Option[Selection.Step],
  ): Option[(PhysicalOp, F, Selection.Step)] =
    project.flatMap { (under, fn) =>
      if deeperMap(under) then None
      else slot.map(step => (under, fn, step))
    }

  /** One int slot above one int-pair project. */
  def aboveIntProject(child: PhysicalOp): Option[(PhysicalOp, AnyRef, Selection.Step)] =
    above(intProjectUnderSlot(child), oneIntSlot(child))

  /** One long slot above one long-pair project. */
  def aboveLongProject(child: PhysicalOp): Option[(PhysicalOp, AnyRef, Selection.Step)] =
    above(longProjectUnderSlot(child), oneLongSlot(child))

  /** One string key or int value above one string-pair project. */
  def aboveStringProject(child: PhysicalOp): Option[(PhysicalOp, AnyRef, Selection.Step)] =
    above(stringProjectUnderSlot(child), oneStringSlot(child))

  /** One int slot above one int key map. */
  def aboveIntMap(child: PhysicalOp): Option[(PhysicalOp, Int => Int, Selection.Step)] =
    val matched = underSlot(child).collect {
      case PhysicalOp.MapKey(under, fn) if intPairs(child) => (under, fn)
    }
    above(matched, oneIntSlot(child))

  /** The plan under a pair project and the function the interpreter would adapt. */
  def bareProject(child: PhysicalOp): Option[(PhysicalOp, AnyRef)] =
    child match
      case PhysicalOp.Project(under, fn) => Some((under, fn))
      case _ => None

  /** The operator's columns, or a row-path fallback when a pair component is null. */
  def readUnder(action: String, under: PhysicalOp, in: KeyedIn): Executor.Columns =
    nullPairs(action)(
      RunColumns.interpretAt(under, in.selectedPartition, in.preserveAbsence, in.ordinals),
    )

  /** Int-pair batches, or `expected` when the columns are another kind. */
  def readIntBatches(
      action: String,
      under: PhysicalOp,
      in: KeyedIn,
      expected: String,
  ): Vector[ColumnBatch] =
    readUnder(action, under, in) match
      case Executor.Columns.Pairs(batches) => batches
      case _ => throw new IllegalStateException(expected)

  /** Long-pair batches, or `expected` when the columns are another kind. */
  def readLongBatches(
      action: String,
      under: PhysicalOp,
      in: KeyedIn,
      expected: String,
  ): Vector[ColumnBatch] =
    readUnder(action, under, in) match
      case Executor.Columns.LongPairs(batches) => batches
      case _ => throw new IllegalStateException(expected)

  /** String-pair batches, or `expected` when the columns are another kind. */
  def readStringBatches(
      action: String,
      under: PhysicalOp,
      in: KeyedIn,
      expected: String,
  ): Vector[ColumnBatch] =
    readUnder(action, under, in) match
      case Executor.Columns.StringPairs(batches) => batches
      case _ => throw new IllegalStateException(expected)

  /**
   * A reduce refuses an empty partition vector. A count does not ask: an empty count is a result.
   */
  def occupied(batches: Vector[ColumnBatch]): Vector[ColumnBatch] =
    if batches.nonEmpty then batches
    else throw new IllegalStateException("columnar pairs have no partitions")

  /** Runs body. A null pair component becomes a row-path fallback named for the action. */
  inline def nullPairs[A](inline action: String)(inline body: A): A =
    try body
    catch
      case _: NullPointerException =>
        throw new ColumnarFallback(action + " source has a null pair component")

  /** A second map under the project. Filters between the maps are peeled first. */
  def deeperMap(op: PhysicalOp): Boolean =
    pastMap(PredicatePlan.childOf(op))

  /** A map node under the filters. The steps would see its output. */
  def pastMap(op: PhysicalOp): Boolean = op match
    case PhysicalOp.Project(_, _) | PhysicalOp.MapKey(_, _) | PhysicalOp.MapValue(_, _) |
        PhysicalOp.IntLongMapValue(_, _) | PhysicalOp.Pipeline(_, _) =>
      true
    case _ => false

  /** Int pairs. A long project and a string project are not this check. */
  def intPairs(op: PhysicalOp): Boolean = op.kind match
    case PhysicalOp.Kind.Pairs => true
    case _ => false

  /** Long pairs, including a project and one slot above that project. */
  def longPairs(op: PhysicalOp): Boolean = op.kind match
    case PhysicalOp.Kind.LongPairs => true
    case _ => false
