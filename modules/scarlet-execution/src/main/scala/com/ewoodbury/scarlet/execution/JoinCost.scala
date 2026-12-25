package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.core.ColumnKind
import com.ewoodbury.scarlet.core.internal.{
  ColumnCompare,
  ColumnLiteral,
  CompareOp,
  StreamedPartitions,
}

/**
 * Picks broadcast for an unhinted inner join when the build side's row count is already known.
 *
 * The count is the sum of [[scala.collection.Iterable.knownSize]] on a scan, the same number
 * [[Rel.Scan]] stores as `rows` when the source is bound. A negative size is unknown, and the join
 * stays a hash join. A wide filter, project, or compute over a scan still uses that scan's stored
 * count as an upper bound. A typed filter, an aggregate, and any other operator stay unknown. This
 * does not sample and does not estimate a predicate. The build side is the right child, the same
 * side [[PlanJoin]] broadcasts. An unhinted inner join with two known counts puts the smaller side
 * on the right in [[ColumnLower]] and projects back, so the source order in the plan stays.
 */
private[execution] object JoinCost:

  /**
   * True when `build` is a scan, or a row-preserving wrapper over one, that fits the broadcast
   * build budget. A streamed scan with a footer count and a schema is sized by estimated bytes;
   * other known scans keep the row threshold.
   */
  def preferBroadcast(build: PhysicalOp): Boolean = broadcastBytes(build) match
    case Some(bytes) => bytes <= PhysicalPlanner.activeConf.broadcastBuildBudgetBytes
    case None =>
      knownRows(build).exists(_ <= PhysicalPlanner.activeConf.broadcastJoinThreshold)

  /**
   * Estimated retained bytes of a streamed build side: rows times schema bytes plus hash slots.
   */
  private def broadcastBytes(op: PhysicalOp): Option[Long] = op match
    case PhysicalOp.WideFilter(child, _, _) => broadcastBytes(child)
    case PhysicalOp.WideProject(child, _, _) => broadcastBytes(child)
    case PhysicalOp.Scan(_, stream: StreamedPartitions) =>
      TableScanRun.streamedRows(stream).map { rows =>
        rows * (stream.schema.map(field => bytesPerRow(field.kind)).sum + 32L)
      }
    case _ => None

  private def bytesPerRow(kind: ColumnKind): Long = kind match
    case ColumnKind.Bool => 1L
    case ColumnKind.Int32 | ColumnKind.Date | ColumnKind.Float32 => 4L
    case ColumnKind.Utf8 | ColumnKind.Binary => 16L
    case ColumnKind.Uuid => 16L
    case _ => 8L

  /**
   * Post-filter row estimate for build-side choice: a known scan count scaled by each
   * [[PhysicalOp.WideFilter]] on the path (equality one in twenty, a range one in three, anything
   * else one in ten), and the larger side for a join. Unknown when no scan count is known.
   * [[knownRows]] stays the unfiltered count for the broadcast budget.
   */
  private[execution] def estimatedRows(op: PhysicalOp): Option[Long] = op match
    case PhysicalOp.WideFilter(child, _, compare) =>
      estimatedRows(child).map(rows => math.max(1L, math.round(rows * selectivity(compare))))
    case PhysicalOp.WideProject(child, _, _) => estimatedRows(child)
    case PhysicalOp.WideJoin(left, right, _, _, _) =>
      for
        leftRows <- estimatedRows(left)
        rightRows <- estimatedRows(right)
      yield math.max(leftRows, rightRows)
    case other => knownRows(other)

  private def selectivity(compare: ColumnCompare): Double =
    // A computed boolean flag filter (`Eq(Bool(true))` on an appended flag column) is the
    // materialized form of an underlying predicate already counted elsewhere; charging the
    // equality rate here double-counts it and flips build sides. Leave the count unchanged.
    if compare.op == CompareOp.Eq || compare.op == CompareOp.Ne then
      compare.literal match
        case _: ColumnLiteral.Bool => 1.0
        case _ => if compare.op == CompareOp.Eq then 0.05 else 0.1
    else if compare.op == CompareOp.Gt || compare.op == CompareOp.Ge ||
      compare.op == CompareOp.Lt || compare.op == CompareOp.Le
    then 1.0 / 3.0
    else 0.1

  /**
   * Row count of a scan whose every partition stores its size. Wrappers that never add rows reuse
   * it.
   */
  private[execution] def knownRows(op: PhysicalOp): Option[Long] = op match
    case PhysicalOp.WideFilter(child, _, _) => knownRows(child)
    case PhysicalOp.WideProject(child, _, _) => knownRows(child)
    case PhysicalOp.Scan(_, partitions: StreamedPartitions) =>
      TableScanRun.streamedRows(partitions)
    case PhysicalOp.Scan(_, partitions) =>
      partitions.foldLeft(Option(0L)) { (acc, part) =>
        acc.flatMap { total =>
          val size = part.data.knownSize
          if size < 0 then None else Some(total + size.toLong)
        }
      }
    case _ => None
