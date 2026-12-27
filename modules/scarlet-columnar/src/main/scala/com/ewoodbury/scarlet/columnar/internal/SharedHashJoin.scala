package com.ewoodbury.scarlet.columnar.internal

import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind}

/**
 * Single-node shared hash join. The build side is concatenated and hashed once, then probe batches
 * are split into row-range slices and dealt round-robin into `partitions` buckets, each slice
 * probed directly against that read-only table without copying probe input, keeping
 * [[WideJoin.hash]]'s one output per partition. Unlike [[WideJoin.hash]], neither side is split
 * and copied by key hash. `BuildOnce` probes read the built table and allocate only per-call
 * output, so concurrent bucket probes are safe. Falls back to [[WideJoin.hash]] for binary and
 * uuid keys (whose match builds a local table per probe) and when spill is on and the build
 * estimate is over budget. Rows within a bucket follow probe order.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] object SharedHashJoin:

  def shared(
      left: Seq[ColumnBatch],
      right: Seq[ColumnBatch],
      leftFields: Vector[ColumnField],
      rightFields: Vector[ColumnField],
      leftKey: Int,
      rightKey: Int,
      partitions: Int,
      conf: EngineConfig,
      eval: WideJoin.BucketEval = WideJoin.sequentialEval,
  ): (Vector[ColumnField], Vector[ColumnBatch]) =
    val kind = WideJoin.keyKind(leftFields, rightFields, leftKey, rightKey)
    val buildRows = right.foldLeft(0L)((sum, batch) => sum + batch.length.toLong)
    if (
        kind == ColumnKind.Binary || kind == ColumnKind.Uuid ||
        buildRows > Int.MaxValue.toLong ||
        (conf.spillEnabled && buildRows > 0 &&
          WideExchange.retainedBytes(buildRows.toInt, WideJoin.hashedLong(kind)) >
          conf.spillBudgetBytes)
      )
    then
      WideJoin.hash(
        left,
        right,
        leftFields,
        rightFields,
        leftKey,
        rightKey,
        partitions,
        conf,
        eval,
      )
    else
      val fields = WideJoin.outputFields(leftFields, rightFields, rightKey)
      val width = math.max(partitions, 1)
      val build = WideJoin.concat(right, rightFields, Vector.empty, -1)
      val probes = left.filter(_.length > 0).toArray
      if (build.length == 0 || probes.isEmpty) then
        (fields, Vector.fill(width)(WideJoin.empty(leftFields, rightFields, rightKey)))
      else
        val index = WideJoin.buildIndex(build, rightKey, kind)
        val totalRows = probes.map(_.length.toLong).sum
        val sliceRows = math.max(1024, (totalRows / (width.toLong * 4)).toInt)
        val units = probes.flatMap(probe => ColumnBatches.slice(probe, sliceRows))
        val batches = eval(
          (0 until width).toVector,
          part =>
            var matched: Vector[ColumnBatch] = Vector.empty
            var at = part
            while at < units.length do
              val found = WideJoin.matchWith(units(at), index, build, leftKey, rightKey, kind)
              if (found.length > 0) then matched = matched :+ found
              at += width
            matched match
              case Vector() => WideJoin.empty(leftFields, rightFields, rightKey)
              case Vector(single) => single
              case many => ColumnBatches.concat(many),
        )
        (fields, batches)
