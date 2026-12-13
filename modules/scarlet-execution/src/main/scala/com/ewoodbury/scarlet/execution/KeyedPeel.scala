package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.{
  ColumnBatch,
  ColumnarFallback,
  FoldedCount,
  Selected,
  Selection,
}
import com.ewoodbury.scarlet.core.Plan

/**
 * One keyed aggregate arm's input: the plan and operator, the take selector, the scan demand, and
 * the morsel shape. Every count, reduce, and count-sum arm reads the same eight values.
 */
private[execution] final case class KeyedIn(
    source: Plan[_],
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
    FilterChain.selected(source, child, selectedPartition, preserveAbsence, ordinals)

  /** The child's columns, as [[ColumnarInterpreter.interpretAt]] writes them. */
  def interpret: ColumnarInterpreter.Columns =
    ColumnarInterpreter.interpretAt(source, child, selectedPartition, preserveAbsence, ordinals)

private[execution] object KeyedIn:

  /** The arm input with the active query's shuffle width, parallelism, and batch size. */
  def at(
      source: Plan[_],
      child: PhysicalOp,
      selectedPartition: Option[Int],
      preserveAbsence: Boolean,
      ordinals: Set[Int],
  ): KeyedIn =
    val width = ColumnarPlanner.shuffleWidth
    val workers = ColumnarPlanner.parallelism
    KeyedIn(
      source,
      child,
      selectedPartition,
      preserveAbsence,
      ordinals,
      width,
      workers,
      ColumnarPlanner.batchSize,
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
  def oneIntSlot(source: Plan[_], child: PhysicalOp): Option[Selection.Step] =
    PredicatePlan.compile(source, child).flatMap { compiled =>
      PredicatePlan.selectionSteps(compiled) match
        case Some(Vector(step @ Selection.Step.Int32(column, _))) if column == 0 || column == 1 =>
          Some(step)
        case _ => None
    }

  /** One long key or value. A row step and a second slot are `None`. */
  def oneLongSlot(source: Plan[_], child: PhysicalOp): Option[Selection.Step] =
    PredicatePlan.compile(source, child).flatMap { compiled =>
      PredicatePlan.selectionSteps(compiled) match
        case Some(Vector(step @ Selection.Step.Int64(column, _))) if column == 0 || column == 1 =>
          Some(step)
        case _ => None
    }

  /** One string key or int value. A row step and a second slot are `None`. */
  def oneStringSlot(source: Plan[_], child: PhysicalOp): Option[Selection.Step] =
    PredicatePlan.compile(source, child).flatMap { compiled =>
      PredicatePlan.selectionSteps(compiled) match
        case Some(Vector(step @ Selection.Step.Utf8(0, _))) => Some(step)
        case Some(Vector(step @ Selection.Step.Int32(1, _))) => Some(step)
        case _ => None
    }

  /** The plan and operator under one key or value slot filter. The two sides have to agree. */
  def underSlot(source: Plan[_], child: PhysicalOp): Option[(Plan[_], PhysicalOp)] =
    (source, child) match
      case (Plan.FilterKeysOp(plan, _), PhysicalOp.Filter(op, PhysicalOp.Slot.Key, _)) =>
        Some((plan, op))
      case (Plan.FilterValuesOp(plan, _), PhysicalOp.Filter(op, PhysicalOp.Slot.Value, _)) =>
        Some((plan, op))
      case _ => None

  /** Runs body. A null pair component becomes a row-path fallback named for the action. */
  inline def nullPairs[A](inline action: String)(inline body: A): A =
    try body
    catch
      case _: NullPointerException =>
        throw new ColumnarFallback(action + " source has a null pair component")

  /** A second map under the project. Filters between the maps are peeled first. */
  def deeperMap(plan: Plan[_], op: PhysicalOp): Boolean =
    val (underPlan, underOp) = PredicatePlan.childOf(plan, op)
    val physical = underOp match
      case PhysicalOp.Project(_, _) | PhysicalOp.MapKey(_, _) | PhysicalOp.MapValue(_, _) |
          PhysicalOp.Pipeline(_, _) =>
        true
      case _ => false
    pastMap(underPlan) || physical

  /** A map under the filters. The steps would see its output. */
  def pastMap(plan: Plan[_]): Boolean = plan match
    case Plan.MapOp(_, _) | Plan.MapValuesOp(_, _) | Plan.MapIntKeyOp(_, _) |
        Plan.FlatMapOp(_, _) | Plan.FlatMapValuesOp(_, _) | Plan.MapPartitionsOp(_, _) =>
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

  /**
   * A sorted int-key batch with a null key. The pair kernel drops that row and the row path keeps
   * it, so the folded path refuses.
   */
  def sortDropsNullKey(op: PhysicalOp, batches: Vector[ColumnBatch]): Boolean =
    op match
      case PhysicalOp.Sort(_, SortForm.SortByIntKey) => FoldedCount.absentIntKey(batches)
      case _ => false
