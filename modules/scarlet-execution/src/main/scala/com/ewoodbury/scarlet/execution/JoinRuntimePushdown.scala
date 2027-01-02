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
   * The streamed scan that column `key` of the tree comes from, and its field there. Filters,
   * projects, computes, and joins between are followed back to the scan. Every row of the tree
   * holds one row of that scan, so a scan row whose key the join above cannot match makes no row
   * that join keeps. The optional side of an outer join, a computed key, a limit, or any other
   * barrier returns `None`, and the join filters the probe batches after the scan instead.
   */
  def probeScanInfo(
      tree: Tree,
      key: Int,
  ): Option[(Seq[Partition[?]], ColumnField)] =
    probeScans(tree, key) match
      case Vector(one) => Some(one)
      case _ => None

  /**
   * Every streamed scan that column `key` of the tree comes from through filters, projections,
   * computes, joins, and UNION ALL. A UNION ALL has one output column for each arm, so a key names
   * the matching column in every arm; all arms must share the width. Other barriers return no
   * scan, and the join filters the probe batches after the scan instead.
   */
  type ScanTarget = (Seq[Partition[?]], ColumnField)
  private val NoScans: Vector[ScanTarget] = Vector.empty[ScanTarget]

  def probeScans(
      tree: Tree,
      key: Int,
  ): Vector[ScanTarget] =
    val scans = tree match
      case Tree.Scan(scan) =>
        scan.partitions match
          case stream: StreamedPartitions =>
            stream.schema
              .lift(key)
              .map(field => Vector[ScanTarget]((stream, field)))
              .getOrElse(NoScans)
          case _ => NoScans
      case Tree.Chain(input, pieces) =>
        width(input).toVector.flatMap { size =>
          walkPieces(pieces.toArray, 0, Array.tabulate(size)(identity), key).toVector.flatMap {
            mapped => probeScans(input, mapped)
          }
        }
      case join: Tree.Join =>
        join.sides.names match
          case None => NoScans
          case Some((left, right)) =>
            join.keep.fold(Option(key))(kept => kept.toVector.sorted.lift(key)) match
              case None => NoScans
              case Some(output) =>
                if output < left.size then probeScans(join.left, output)
                else if join.outer then NoScans
                else
                  val at = output - left.size
                  val input = if at >= join.rightKey then at + 1 else at
                  if input < right.size then probeScans(join.right, input) else NoScans
      case Tree.Union(left, right) =>
        (width(left), width(right)) match
          case (Some(l), Some(r)) if l == r && key >= 0 && key < l =>
            probeScans(left, key) ++ probeScans(right, key)
          case _ => NoScans
      case _ => NoScans
    scans

  /** As [[probeScanInfo]], for each arm of the unions in the tree that comes from a scan. */
  def probeScans(tree: Tree, key: Int): Vector[(Seq[Partition[?]], ColumnField)] =
    tree match
      case Tree.Union(left, right) => probeScans(left, key) ++ probeScans(right, key)
      case Tree.Chain(input, pieces) =>
        width(input)
          .flatMap(size => walkPieces(pieces.toArray, 0, Array.tabulate(size)(identity), key))
          .toVector
          .flatMap(probeScans(input, _))
      case other => probeScanInfo(other, key).toVector

  private def width(tree: Tree): Option[Int] = tree match
    case Tree.Union(left, right) => width(left).orElse(width(right))
    case Tree.Chain(input, pieces) =>
      width(input).flatMap(size => widthAfter(pieces, size))
    case Tree.Scan(scan) =>
      scan.partitions match
        case stream: StreamedPartitions => Some(stream.schema.length)
        case _ => None
    case Tree.Union(left, right) =>
      (width(left), width(right)) match
        case (Some(l), Some(r)) if l == r => Some(l)
        case _ => None
    case Tree.Chain(input, pieces) =>
      width(input).map(size =>
        pieces.foldLeft(size)((count, piece) =>
          piece match
            case Piece.Narrow(steps) =>
              steps.foldLeft(count) {
                case (_, Step.Project(spec)) => spec.size
                case (at, Step.Compute(_, _)) => at + 1
                case (at, Step.Filter(_, _)) => at
              }
            case _ => count,
        ),
      )
    case join: Tree.Join =>
      join.keep
        .map(_.size)
        .orElse(join.sides.names.map((left, right) => left.size + right.size - 1))
    case _ => None

  /** How many columns narrow `pieces` give for rows of `size` columns. */
  private def widthAfter(pieces: Vector[Piece], size: Int): Option[Int] =
    pieces.foldLeft(Option(size)) {
      case (Some(now), Piece.Narrow(steps)) =>
        Some(steps.foldLeft(now) {
          case (_, Step.Project(spec)) => spec.size
          case (wide, Step.Compute(_, _)) => wide + 1
          case (wide, Step.Filter(_, _)) => wide
        })
      case _ => None
    }

  @tailrec
  private def walkPieces(
      pieces: Array[Piece],
      index: Int,
      mapping: Array[Int],
      key: Int,
  ): Option[Int] =
    if index >= pieces.length then mapping.lift(key).filter(_ >= 0)
    else
      pieces(index) match
        case Piece.Narrow(steps) =>
          walkSteps(steps.toArray, 0, mapping) match
            case Some(next) => walkPieces(pieces, index + 1, next, key)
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

  /**
   * The scan and key field of `right` when it is a large table read whole. Its own keys would
   * filter next to nothing of `left`, so it is better read second, for the keys `left` has. Two
   * whole tables stay as they are.
   */
  def largeTable(
      right: Tree,
      key: Int,
      left: Tree,
  ): Option[(Seq[Partition[?]], ColumnField)] =
    if wholeTable(right, LargeRows) && !wholeTable(left, LargeRows) then probeScanInfo(right, key)
    else None

  /** Rows whose hash table no longer fits the first caches. */
  private val LargeRows = 1L << 16

  /** True for a table of more than `least` rows with only projections and computes on it. */
  def wholeTable(tree: Tree, least: Long): Boolean = tree match
    case Tree.Scan(scan) =>
      TableScanRun.streamedTests(scan.partitions).isEmpty &&
      TableScanRun.streamedRows(scan.partitions).exists(_ > least)
    case Tree.Chain(input, pieces) => wholeTable(input, least) && pieces.forall(keepsRows)
    case _ => false

  /** True when the groups are filtered after they are made. */
  def having(tree: Tree): Boolean = tree match
    case Tree.Chain(_, pieces) =>
      pieces
        .dropWhile {
          case _: Piece.Group | _: Piece.GroupList => false
          case _ => true
        }
        .drop(1)
        .exists(!keepsRows(_))
    case _ => false

  private def keepsRows(piece: Piece): Boolean = piece match
    case Piece.Narrow(steps) =>
      steps.forall {
        case Step.Filter(_, _) => false
        case Step.Project(_) | Step.Compute(_, _) => true
      }
    case _ => false

  /**
   * The streamed scan and key field when the tree is a chain over one scan whose group pieces
   * (`Group` or `GroupList`) feed the join key, and `key` names a group key in the final output.
   * `keyAt` tracks, per current output ordinal, the scan ordinal of a group key (`-1` for anything
   * else), through narrow pieces before and after a group. A key of every group in the chain, as
   * [[DistinctGroup]] makes, still names whole groups, so rows without it change no other group.
   * Any other barrier, or a join key that is not a group key, returns `None`.
   */
  def groupScanInfo(
      tree: Tree,
      key: Int,
  ): Option[(Seq[Partition[?]], ColumnField)] =
    tree match
      case Tree.Chain(Tree.Scan(scan), pieces) =>
        scan.partitions match
          case stream: StreamedPartitions =>
            val initial = Array.tabulate(stream.schema.length)(index => index)
            walkGroupPieces(pieces.toArray, 0, initial, seenGroup = false, stream, key)
          case _ => None
      case _ => None

  @tailrec
  private def walkGroupPieces(
      pieces: Array[Piece],
      index: Int,
      keyAt: Array[Int],
      seenGroup: Boolean,
      stream: StreamedPartitions,
      key: Int,
  ): Option[(Seq[Partition[?]], ColumnField)] =
    if index >= pieces.length then
      if seenGroup && key >= 0 && key < keyAt.length && keyAt(key) >= 0 then
        stream.schema.lift(keyAt(key)).map(field => (stream, field))
      else None
    else
      pieces(index) match
        case Piece.Narrow(steps) =>
          walkGroupSteps(steps.toArray, 0, keyAt) match
            case Some(next) => walkGroupPieces(pieces, index + 1, next, seenGroup, stream, key)
            case None => None
        case Piece.Group(groupKey, _, key2, distinct, _) =>
          if groupKey >= 0 && groupKey < keyAt.length && keyAt(groupKey) >= 0 then
            // Classic group emits key, optional second key, count, up to three classic measures
            // (sum/min/max or min/max/textMin), and an optional distinct count. Only key ordinals
            // trace back to the scan; every measure slot is -1.
            val keySlots = key2 match
              case Some(second) =>
                val secondScan =
                  if second >= 0 && second < keyAt.length then keyAt(second) else -1
                Array(keyAt(groupKey), secondScan)
              case None => Array(keyAt(groupKey))
            val measureSlots = 1 + 3 + (if distinct.isDefined then 1 else 0)
            val next = keySlots ++ Array.fill(measureSlots)(-1)
            walkGroupPieces(pieces, index + 1, next, true, stream, key)
          else None
        case Piece.GroupList(keys, measures) =>
          if keys.forall(k => k >= 0 && k < keyAt.length && keyAt(k) >= 0) then
            val keyArray = keys.toArray
            // Output is the keys, a count, then one column per measure.
            val next = Array.tabulate(keyArray.length)(at => keyAt(keyArray(at))) ++ Array.fill(
              measures.length + 1,
            )(-1)
            walkGroupPieces(pieces, index + 1, next, true, stream, key)
          else None
        case _ => None

  @tailrec
  private def walkGroupSteps(
      steps: Array[Step],
      index: Int,
      keyAt: Array[Int],
  ): Option[Array[Int]] =
    if index >= steps.length then Some(keyAt)
    else
      steps(index) match
        case Step.Filter(_, _) => walkGroupSteps(steps, index + 1, keyAt)
        case Step.Project(spec) =>
          val specArray = spec.toArray
          if specArray.forall((source, _) => source >= 0 && source < keyAt.length) then
            val next = Array.tabulate(specArray.length)(at => keyAt(specArray(at)._1))
            walkGroupSteps(steps, index + 1, next)
          else None
        case Step.Compute(_, _) =>
          val next = new Array[Int](keyAt.length + 1)
          System.arraycopy(keyAt, 0, next, 0, keyAt.length)
          next(keyAt.length) = -1
          walkGroupSteps(steps, index + 1, next)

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
