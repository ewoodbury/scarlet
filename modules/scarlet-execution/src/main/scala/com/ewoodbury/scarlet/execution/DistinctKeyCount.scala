package com.ewoodbury.scarlet.execution

import scala.annotation.tailrec

import com.ewoodbury.scarlet.columnar.internal.{
  ClosedKernelRefusal,
  ColumnBatch,
  ColumnHash,
  Int32Column,
  Selection,
}

/**
 * Distinct count of int keys taken from an int-pair filter stack.
 *
 * The physical shape stays `Dedupe(Exchange(Key(...)))`. `collect` of `distinct` still runs
 * [[com.ewoodbury.scarlet.columnar.internal.DistinctKernel]]. This count runs the compiled pair
 * stack through [[RunColumns.foldPairGroup]], the same fused group fold the typed count-by-key
 * uses: one emitted group of [[WideGroup.Keys]] per distinct key. When the compiled route declines
 * — an uncovered stack, few rows, a spill estimate, or a partition it does not wrap — the count
 * uses the groups [[RunCount]] publishes for that stack instead: one occupied slot of
 * [[com.ewoodbury.scarlet.columnar.internal.HashCount]] per present key. A null key is one more
 * value when a value filter keeps it, the same rule as
 * [[com.ewoodbury.scarlet.columnar.internal.DistinctKernel]]. A key or row step drops a null
 * before the distinct. A string key and a bare scan stay on the published path. An over-budget
 * table returns `None`, and that published path runs. The distinct-key table is reserved against
 * the query's memory account once, before it is built, and released on return.
 */
private[execution] object DistinctKeyCount:

  private val ordinals: Set[Int] = Set(0, 1)

  def of(op: PhysicalOp, query: QueryContext): Option[Long] =
    stack(op) match
      case None => None
      case Some(child) =>
        // Reserve on the query's own account, not the active-context one, so a refused
        // reservation propagates as MemoryLimitExceededException instead of falling back.
        try
          Some(
            query.memory.withReservation(floorEstimate) { counted(child, query) },
          )
        catch case _: ClosedKernelRefusal => None

  /** One-row floor for the distinct-key table: the batch lengths are built inside the fold. */
  private def floorEstimate: Long =
    WideGroupSpill.retainedBytes(1, 2) + 8L * ColumnHash.tableSize(1)

  private def stack(op: PhysicalOp): Option[PhysicalOp] =
    op match
      case PhysicalOp.Dedupe(PhysicalOp.Exchange(PhysicalOp.Column(child, 0))) if admits(child) =>
        Some(child)
      case _ =>
        None

  private def admits(child: PhysicalOp): Boolean =
    child.kind == PhysicalOp.Kind.Pairs && pairStack(child)

  private def pairStack(child: PhysicalOp): Boolean =
    PredicatePlan.compile(child) match
      case Some(compiled) =>
        PredicatePlan.selectionSteps(compiled) match
          case Some(steps) if steps.nonEmpty && steps.forall(pairSlot) =>
            PredicatePlan.childOf(child) match
              case PhysicalOp.Scan(PhysicalOp.Kind.Pairs, _) => true
              case _ => false
          case _ =>
            false
      case None =>
        false

  private def pairSlot(step: Selection.Step): Boolean = step match
    case Selection.Step.Int32(_, _) | Selection.Step.IntPair(_) => true
    case _ => false

  private def counted(child: PhysicalOp, query: QueryContext): Long =
    fused(child, query).getOrElse(RunCount.groupRows(child, ordinals)) + nullKey(child)

  /**
   * The compiled pair stack folded in the group kernel's own pass: one emitted group per distinct
   * key. [[scala.None]] when the compiled route declines the stack, and the published count groups
   * run then.
   */
  private def fused(child: PhysicalOp, query: QueryContext): Option[Long] =
    val group = PhysicalOp.WideGroup(child, 0, 0, None, None, None)
    Executor
      .compiled(group)
      .flatMap(tree => RunColumns.foldPairGroup(tree, query))
      .map(_.length.toLong)

  /** One when a survivor key is null. A key step, a row step, or an owned scan has none. */
  private def nullKey(child: PhysicalOp): Long =
    if (readsKey(child) || ownedScan(child)) then 0L
    else if (survivorNull(child)) then 1L
    else 0L

  private def readsKey(child: PhysicalOp): Boolean =
    PredicatePlan.compile(child) match
      case Some(compiled) =>
        PredicatePlan.selectionSteps(compiled) match
          case Some(steps) => steps.exists(keyStep)
          case None => true
      case None =>
        true

  private def keyStep(step: Selection.Step): Boolean = step match
    case Selection.Step.Int32(column, _) => column == 0
    case Selection.Step.IntPair(_) => true
    case _ => false

  private def ownedScan(child: PhysicalOp): Boolean =
    import com.ewoodbury.scarlet.core.internal.IntPairArrays

    PredicatePlan.childOf(child) match
      case PhysicalOp.Scan(PhysicalOp.Kind.Pairs, partitions) =>
        partitions.forall { partition =>
          partition.data match
            case _: IntPairArrays => true
            case _ => false
        }
      case _ =>
        false

  private def survivorNull(child: PhysicalOp): Boolean =
    RunColumns.interpretAt(child, None, false, ordinals) match
      case Executor.Columns.Pairs(batches) => batches.exists(nullKeyBatch)
      case _ => false

  private def nullKeyBatch(batch: ColumnBatch): Boolean =
    nullAt(ColumnHash.int32At(batch, 0), 0)

  @tailrec
  private def nullAt(keys: Int32Column, row: Int): Boolean =
    if (row >= keys.length || row >= keys.validity.capacity) then false
    else if (!keys.validity.isValid(row)) then true
    else nullAt(keys, row + 1)
