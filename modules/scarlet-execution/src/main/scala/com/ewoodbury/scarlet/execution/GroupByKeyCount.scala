package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.internal.{ColumnHash, ColumnReduce}
import com.ewoodbury.scarlet.core.internal.AggKind

import Executor.Columns

/**
 * Group count of `groupByKey` without value lists.
 *
 * The shape stays `GroupByKey(Exchange(...))`. `collect` still runs
 * [[com.ewoodbury.scarlet.columnar.internal.GroupByKey]] and builds one value array per group.
 * This count is the occupied slots [[RunCount]] already publishes for that child:
 * [[com.ewoodbury.scarlet.columnar.internal.HashCount]] on int pairs, and the long or string count
 * table otherwise. That cardinality is the number of keys
 * [[com.ewoodbury.scarlet.columnar.internal.GroupByKeyKeys]] would emit. A null key is dropped. A
 * null value still leaves its key. [[DistinctKeyCount]] adds a kept null back for `distinct`; this
 * count does not. The count holds little beyond its input, so it reserves a one-row floor for
 * the count table's retained working set against the active query's memory account, and
 * releases it on return.
 */
private[execution] object GroupByKeyCount:

  /** Both pair columns. A value filter stays on ordinal 1. */
  private val ordinals: Set[Int] = Set(0, 1)

  def of(op: PhysicalOp): Long =
    PhysicalPlanner.activeQueryContext.memory.withReservation(floorEstimate) {
      op match
        case PhysicalOp.Agg(PhysicalOp.Exchange(child), AggForm.GroupByKey, AggKind.GroupByKey) =>
          occupied(child)
        case _ =>
          throw new IllegalStateException("groupByKey count lost its exchange")
    }

  /** One-row floor for the count table: the batch lengths are built inside `RunCount`. */
  private def floorEstimate: Long =
    WideGroupSpill.retainedBytes(1, 2) + 8L * ColumnHash.tableSize(1)

  private def occupied(child: PhysicalOp): Long =
    child match
      case PhysicalOp.IntLongMapValue(under, _) =>
        // The lists are not built. The int key under the map is the group count. The function
        // does not run. A null key is dropped.
        RunCount.groupRows(under, ordinals)
      case _ =>
        occupiedKind(child)

  private def occupiedKind(child: PhysicalOp): Long = child.kind match
    case PhysicalOp.Kind.Pairs =>
      RunCount.groupRows(child, ordinals)
    case PhysicalOp.Kind.LongPairs | PhysicalOp.Kind.StringPairs =>
      rows(RunCount.columns(child, None, false, ordinals))
    case other =>
      throw new IllegalStateException(
        s"groupByKey count expected int, long, or string pairs, found $other",
      )

  private def rows(columns: Columns): Long = columns match
    case Columns.LongCounts(batches) => ColumnReduce.count(batches)
    case Columns.StringPairs(batches) => ColumnReduce.count(batches)
    case other =>
      throw new IllegalStateException(s"groupByKey count expected key counts, found $other")
