package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.internal.RuntimeFilter
import com.ewoodbury.scarlet.core.ColumnField
import com.ewoodbury.scarlet.core.internal.{Partition, Reservation}
import com.ewoodbury.scarlet.execution.Executor.Tree
import com.ewoodbury.scarlet.execution.WideColumnExchange.ColumnSlice

/**
 * Which side of a join is read first, and what its keys keep the scans of the other from reading.
 */
private[execution] object JoinFilters:

  /**
   * The scan and key field of the right side when the left one is read first, to push its keys
   * there: a group on the join key then reads only the rows that can survive the join. That holds
   * for inner and left joins alike (right and full outer joins never reach this tree). A `HAVING`
   * group against a whole table goes the other way: the few groups that are left filter the
   * table's scan.
   */
  def leftFirst(
      join: Tree.Join,
      query: QueryContext,
  ): Option[(Seq[Partition[?]], ColumnField)] =
    if !join.outer && JoinRuntimePushdown.having(join.right) &&
      JoinRuntimePushdown.wholeTable(join.left, query.conf.broadcastJoinThreshold)
    then None
    else
      JoinRuntimePushdown
        .groupScanInfo(join.right, join.rightKey)
        .orElse(JoinRuntimePushdown.largeTable(join.right, join.rightKey, join.left))

  /**
   * Pushes the keys of the finished left side, column `key` of `left`, into the scan that
   * [[leftFirst]] found. `held` keeps the bytes of the filter, which the caller closes after the
   * scan.
   */
  def intoRight(
      target: (Seq[Partition[?]], ColumnField),
      left: Seq[Partition[ColumnSlice]],
      key: Int,
      held: Reservation,
  ): Unit =
    val (parts, field) = target
    val slices = left.iterator.flatMap(_.data.iterator).toVector
    val leftKind = slices.headOption.flatMap(_.fields.lift(key)).map(_.kind)
    val leftRows = slices.iterator.map(_.batch.length.toLong).sum
    // A filter of most of the table's keys would cost more than it saves.
    if leftKind.contains(field.kind) &&
      TableScanRun.streamedRows(parts).forall(_ > leftRows * 2L)
    then
      val built = RuntimeFilter.build(
        slices.map(_.batch),
        key,
        field.kind,
        TableScanRun.streamedRows(parts).getOrElse(0L),
        held,
      )
      built.foreach { found =>
        val _ = TableScanRun.installRuntimeFilter(parts, found, field.name)
      }

  /**
   * Pushes the keys of the finished right side of an inner join, column `key` of `right`, into the
   * scan of the left one. Gives what filters the left rows once more when they are there. `held`
   * keeps the bytes of the filter, which the caller closes after that.
   */
  def intoLeft(
      join: Tree.Join,
      right: Seq[Partition[ColumnSlice]],
      key: Int,
      query: QueryContext,
      held: Reservation,
  ): Seq[Partition[ColumnSlice]] => Seq[Partition[ColumnSlice]] =
    val slices = right.iterator.flatMap(_.data.iterator).toVector
    val buildFields = slices.headOption.map(_.fields)
    val scanned = JoinRuntimePushdown.probeScans(join.left, join.leftKey)
    // Rows of a group whose key cannot match are not needed either.
    val grouped = JoinRuntimePushdown.groupScanInfo(join.left, join.leftKey).toVector
    val probeScans = scanned ++ grouped
    val probeRows =
      val rows = probeScans.flatMap((parts, _) => TableScanRun.streamedRows(parts))
      if probeScans.nonEmpty && rows.size == probeScans.size then Some(rows.sum) else None
    val built = buildFields.flatMap(fields =>
      fields.lift(key).flatMap { field =>
        RuntimeFilter.build(
          slices.map(_.batch),
          key,
          field.kind,
          probeRows.getOrElse(0L),
          held,
        )
      },
    )
    val matching = probeScans.filter((_, field) => built.exists(_.kind == field.kind))
    matching.foreach { (parts, field) =>
      built.filter(_.kind == field.kind).foreach { found =>
        val _ = TableScanRun.installRuntimeFilter(parts, found, field.name)
      }
    }
    // Each arm of a union has scans of its own.
    if probeScan.isEmpty then
      for
        found <- built
        (parts, field) <- JoinRuntimePushdown.probeScans(join.left, join.leftKey)
        if field.kind == found.kind
      do
        val _ = TableScanRun.installRuntimeFilter(parts, found, field.name)
    val probeKind =
      matching.headOption
        .map(_._2.kind)
        .orElse(buildFields.flatMap(_.lift(key)).map(_.kind))
    (built, probeKind) match
      case (Some(found), Some(kind)) =>
        JoinRuntimePushdown.filterProbeParts(
          _,
          join.leftKey,
          kind,
          found,
          math.max(query.conf.threadPoolSize, 1),
        )
      case _ => identity
