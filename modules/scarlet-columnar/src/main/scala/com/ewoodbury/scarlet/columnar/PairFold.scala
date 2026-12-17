package com.ewoodbury.scarlet.columnar

import com.ewoodbury.scarlet.core.*

/**
 * The typed pair stack's per-column steps and the one chunked pass that runs them, split out of
 * [[NarrowPipeline]] to keep that file under the source-length cap. The steps and the fold are the
 * pair half of the narrow pipeline: [[NarrowPipeline.foldPairs]] used to live there, and the plan
 * it builds is the same [[NarrowPipeline.Plan]].
 */
object PairFold:

  /**
   * One opaque per-column operation of a typed pair stack, in stack order: a keep narrows the
   * chunk selection, a map rewrites its column. A keep drops a null component without running its
   * predicate, a map leaves a null component null without running its function. The field is
   * `column`, not `ordinal`: a Scala 3 enum already defines `ordinal` as the case index.
   */
  enum PairOp:
    case Keep(column: Int, keep: Int => Boolean)
    case Map(column: Int, map: Int => Int)
    case KeepLong(column: Int, keep: Long => Boolean)
    case MapLong(column: Int, map: Long => Long)

  private[columnar] val PairFields =
    Vector(ColumnField("key", ColumnKind.Int32), ColumnField("value", ColumnKind.Int32))

  private[columnar] val PairFieldsLong =
    Vector(ColumnField("key", ColumnKind.Int64), ColumnField("value", ColumnKind.Int64))

  /**
   * Feeds the survivors of a typed pair stack to `sink` in one chunked pass: `ops` run in stack
   * order, each keep narrowing the chunk selection and each map rewriting its column into chunk
   * scratch. Key and value read at `key` and `value`, which a count group gives the same column.
   * An int op on a long column, or the other way round, is a bug in the caller's stack, not a
   * decline.
   */
  def foldPairs(
      batch: ColumnBatch,
      ops: List[PairOp],
      key: Int,
      value: Int,
      from: Int,
      until: Int,
      sink: NarrowPipeline.RowSink,
  ): Unit =
    val long = batch.columns.headOption.exists(_.logicalType == LogicalType.Int64)
    val fields = if long then PairFieldsLong else PairFields
    val plan = new NarrowPipeline.Plan(fields, batch, from, until)
    ops.foreach {
      case PairOp.Keep(column, keep) => plan.keepPairs(column, keep)
      case PairOp.Map(column, map) => plan.mapPairs(column, map)
      case PairOp.KeepLong(column, keep) => plan.keepPairsLong(column, keep)
      case PairOp.MapLong(column, map) => plan.mapPairsLong(column, map)
    }
    val _ = plan.fold(key, value, sink)
