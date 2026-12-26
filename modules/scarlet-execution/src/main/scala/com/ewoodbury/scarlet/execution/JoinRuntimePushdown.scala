package com.ewoodbury.scarlet.execution

import scala.annotation.tailrec

import com.ewoodbury.scarlet.columnar.internal.NarrowPipeline.Step
import com.ewoodbury.scarlet.columnar.internal.{MorselScheduler, RuntimeFilter}
import com.ewoodbury.scarlet.core.internal.{Partition, StreamedPartitions}
import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind}
import com.ewoodbury.scarlet.execution.Executor.{Piece, Tree}
import com.ewoodbury.scarlet.execution.WideColumnExchange.ColumnSlice

/** Probe-side scan lookup and batch filtering for the runtime join filter. */
private[execution] object JoinRuntimePushdown:

  /**
   * The probe-side scan stream and its key field when the tree is a direct streamed scan, or a
   * chain of filters, projects, and computes over one. The mapping follows the chain's ordinals
   * back to the scan schema; a computed key, a limit, or any other barrier returns `None` and the
   * join filters the probe batches after the scan instead.
   */
  def probeScanInfo(
      tree: Tree,
      key: Int,
  ): Option[(Seq[Partition[?]], ColumnField)] =
    tree match
      case Tree.Scan(scan) =>
        scan.partitions match
          case stream: StreamedPartitions =>
            stream.schema.lift(key).map(field => (stream, field))
          case _ => None
      case Tree.Chain(Tree.Scan(scan), pieces) =>
        scan.partitions match
          case stream: StreamedPartitions =>
            val initial = Array.tabulate(stream.schema.length)(index => index)
            walkPieces(pieces.toArray, 0, initial, stream, key)
          case _ => None
      case _ => None

  @tailrec
  private def walkPieces(
      pieces: Array[Piece],
      index: Int,
      mapping: Array[Int],
      stream: StreamedPartitions,
      key: Int,
  ): Option[(Seq[Partition[?]], ColumnField)] =
    if index >= pieces.length then
      if key >= 0 && key < mapping.length then
        val scanOrdinal = mapping(key)
        if scanOrdinal >= 0 && scanOrdinal < stream.schema.length then
          stream.schema.lift(scanOrdinal).map(field => (stream, field))
        else None
      else None
    else
      pieces(index) match
        case Piece.Narrow(steps) =>
          walkSteps(steps.toArray, 0, mapping) match
            case Some(next) => walkPieces(pieces, index + 1, next, stream, key)
            case None => None
        case _ => None

  @tailrec
  private def walkSteps(
      steps: Array[Step],
      index: Int,
      mapping: Array[Int],
  ): Option[Array[Int]] =
    if index >= steps.length then Some(mapping)
    else
      steps(index) match
        case Step.Filter(_, _) => walkSteps(steps, index + 1, mapping)
        case Step.Project(spec) =>
          val specArray = spec.toArray
          if specArray.forall((source, _) => source >= 0 && source < mapping.length) then
            val next = Array.tabulate(specArray.length)(at => mapping(specArray(at)._1))
            walkSteps(steps, index + 1, next)
          else None
        case Step.Compute(_, _) =>
          val next = new Array[Int](mapping.length + 1)
          System.arraycopy(mapping, 0, next, 0, mapping.length)
          next(mapping.length) = -1
          walkSteps(steps, index + 1, next)

  def filterProbeParts(
      parts: Seq[Partition[ColumnSlice]],
      key: Int,
      kind: ColumnKind,
      filter: RuntimeFilter.JoinFilter,
      parallelism: Int = 1,
  ): Seq[Partition[ColumnSlice]] =
    if filter.kind != kind then parts
    else
      def filterPart(part: Partition[ColumnSlice]): Partition[ColumnSlice] =
        Partition(part.data.map(slice => slice.copy(batch = filter.filterBatch(slice.batch, key))))
      if parts.length < 2 || parallelism <= 1 then parts.map(filterPart)
      else MorselScheduler.map(parts.toVector, parallelism)((_, part) => filterPart(part))
