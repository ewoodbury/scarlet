package com.ewoodbury.scarlet.execution

/**
 * Picks broadcast for an unhinted inner join when the build side's row count is already known.
 *
 * The count is the sum of [[scala.collection.Iterable.knownSize]] on a scan, the same number
 * [[Rel.Scan]] stores as `rows` when the source is bound. A negative size is unknown, and the join
 * stays a hash join. A wide filter, project, or compute over a scan still uses that scan's stored
 * count as an upper bound. A typed filter, an aggregate, and any other operator stay unknown. This
 * does not sample and does not estimate a predicate. The build side is the right child, the same
 * side [[JoinClass]] broadcasts. An unhinted inner join with two known counts puts the smaller
 * side on the right in [[ColumnLower]] and projects back, so the source order in the plan stays.
 */
private[execution] object JoinCost:

  /**
   * True when `build` is a scan, or a row-preserving wrapper over one, at or under the threshold.
   */
  def preferBroadcast(build: PhysicalOp): Boolean = knownRows(build) match
    case Some(rows) => rows <= ColumnarPlanner.activeConf.broadcastJoinThreshold
    case None => false

  /**
   * Row count of a scan whose every partition stores its size. Wrappers that never add rows reuse
   * it.
   */
  private[execution] def knownRows(op: PhysicalOp): Option[Long] = op match
    case PhysicalOp.WideFilter(child, _, _) => knownRows(child)
    case PhysicalOp.WideProject(child, _) => knownRows(child)
    case PhysicalOp.WideCompute(child, _, _) => knownRows(child)
    case PhysicalOp.Scan(_, partitions) =>
      val sizes = partitions.iterator
      var total = 0L
      var known = true
      while (known && sizes.hasNext) {
        val size = sizes.next().data.knownSize
        if (size < 0) then known = false
        else total += size.toLong
      }
      if (known) Some(total) else None
    case _ => None
