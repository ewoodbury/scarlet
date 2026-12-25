package com.ewoodbury.scarlet.execution
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

/** Selectivity-aware reorder of a left-deep chain of inner wide equi-joins. */
private[execution] object JoinChain:

  /**
   * Selectivity-aware reorder of a left-deep chain of inner wide equi-joins. Leaves lower in
   * written order, so each scan takes its own source; the lowered leaves then rebuild in greedy
   * post-filter order, projected back to the written output. Any hint, outer join, unknown
   * estimate, or unchanged order falls back to the pairwise lowering below.
   */
  private[execution] def chainJoin(
      rel: Rel.Join,
      sources: Vector[Plan[?]],
      physical: (Rel, Vector[Plan[?]]) => (Option[PhysicalOp], Vector[Plan[?]]),
  ): Option[(Option[PhysicalOp], Vector[Plan[?]])] =
    flattenJoin(rel)
      .filter { case (leaves, _) => leaves.size >= 3 }
      .flatMap { case (leaves, rawEdges) =>
        lowerLeaves(leaves, sources, physical).flatMap { case (ops, rest) =>
          buildChain(ops, rawEdges).map(joined => (Some(joined), rest))
        }
      }

  private def flattenJoin(rel: Rel): Option[(Vector[Rel], Vector[(Int, Int)])] = rel match
    case Rel.Join(left, right, leftKey, rightKey, broadcast, outer, place, hint)
        if !outer && place == JoinPlace.Wide && broadcast.isEmpty && hint.isEmpty =>
      if right.isInstanceOf[Rel.Join] then None
      else
        flattenJoin(left).map { case (leaves, edges) =>
          (leaves :+ right, edges :+ ((leftKey.ordinal, rightKey.ordinal)))
        }
    case leaf if !leaf.isInstanceOf[Rel.Join] => Some(Vector(leaf), Vector.empty[(Int, Int)])
    case _ => None

  private def lowerLeaves(
      leaves: Vector[Rel],
      sources: Vector[Plan[?]],
      physical: (Rel, Vector[Plan[?]]) => (Option[PhysicalOp], Vector[Plan[?]]),
  ): Option[(Vector[PhysicalOp], Vector[Plan[?]])] =
    leaves.foldLeft(Option((Vector.empty[PhysicalOp], sources))) {
      case (Some((ops, rest)), leaf) =>
        physical(leaf, rest) match
          case (Some(op), after) => Some((ops :+ op, after))
          case _ => None
      case (None, _) => None
    }

  private final case class JoinEdge(
      leftInput: Int,
      leftColumn: Int,
      rightInput: Int,
      rightColumn: Int,
  )

  private def buildChain(
      ops: Vector[PhysicalOp],
      rawEdges: Vector[(Int, Int)],
  ): Option[PhysicalOp] =
    val fields = ops.map(op => WideLowering.fieldsOf(op))
    if fields.exists(_.isEmpty) then None
    else
      val widths = fields.map(_.map(_.size).getOrElse(0))
      replayEdges(
        rawEdges,
        widths,
        1,
        (0 until widths.lift(0).getOrElse(0)).map(column => (0, column)).toVector,
        Vector.empty,
      ).flatMap { case (written, edges) =>
        val estimates = ops.map(op => JoinCost.estimatedRows(op))
        if estimates.exists(_.isEmpty) then None
        else
          val first = estimates.zipWithIndex
            .foldLeft((Long.MaxValue, Int.MaxValue)) {
              case ((bestEstimate, bestIndex), (estimate, index)) =>
                estimate match
                  case Some(value)
                      if value < bestEstimate || (value == bestEstimate && index < bestIndex) =>
                    (value, index)
                  case _ => (bestEstimate, bestIndex)
            }
            ._2
          val startMapping =
            (0 until widths.lift(first).getOrElse(0)).map(column => (first, column)).toVector
          val grownOpt =
            for
              firstOp <- ops.lift(first)
              firstEstimate <- estimates.lift(first).flatten
              grown <- growChain(
                ops,
                estimates,
                widths,
                edges,
                Vector(first),
                firstOp,
                startMapping,
                firstEstimate,
              )
            yield grown
          grownOpt.flatMap { case (order, rebuilt, mapping) =>
            if order == ops.indices.toVector then
              buildWritten(ops, edges, widths).orElse(Some(rebuilt))
            else
              restoreChain(rebuilt, mapping, edges, written, fields)
                .orElse(buildWritten(ops, edges, widths))
                .orElse(Some(rebuilt))
          }
      }

  private def replayEdges(
      rawEdges: Vector[(Int, Int)],
      widths: Vector[Int],
      inputIndex: Int,
      accumulated: Vector[(Int, Int)],
      edges: Vector[JoinEdge],
  ): Option[(Vector[(Int, Int)], Vector[JoinEdge])] =
    if inputIndex >= widths.size then Some((accumulated, edges))
    else
      for
        raw <- rawEdges.lift(inputIndex - 1)
        width <- widths.lift(inputIndex)
        (leftKey, rightKey) = raw
        if leftKey >= 0 && leftKey < accumulated.size && rightKey >= 0 && rightKey < width
        (leftInput, leftColumn) <- accumulated.lift(leftKey)
        next <- replayEdges(
          rawEdges,
          widths,
          inputIndex + 1,
          accumulated ++
            (0 until width).filter(_ != rightKey).map(column => (inputIndex, column)).toVector,
          edges :+ JoinEdge(leftInput, leftColumn, inputIndex, rightKey),
        )
      yield next

  private def buildWritten(
      ops: Vector[PhysicalOp],
      edges: Vector[JoinEdge],
      widths: Vector[Int],
  ): Option[PhysicalOp] =
    val initial = (0 until widths.lift(0).getOrElse(0)).map(column => (0, column)).toVector
    edges
      .foldLeft(Option((ops.lift(0), initial))) {
        case (Some((Some(current), mapping)), edge) =>
          val leftKey = mapping.indexOf((edge.leftInput, edge.leftColumn))
          for
            rightOp <- ops.lift(edge.rightInput)
            if leftKey >= 0
          yield (
            Some(
              ColumnLower.lowerJoin(
                current,
                rightOp,
                JoinKey(leftKey),
                JoinKey(edge.rightColumn),
                None,
                false,
              ),
            ),
            mapping ++
              (0 until widths.lift(edge.rightInput).getOrElse(0))
                .filter(_ != edge.rightColumn)
                .map(column => (edge.rightInput, column))
                .toVector,
          )
        case _ => None
      }
      .flatMap(_._1)

  private def growChain(
      ops: Vector[PhysicalOp],
      estimates: Vector[Option[Long]],
      widths: Vector[Int],
      edges: Vector[JoinEdge],
      joined: Vector[Int],
      current: PhysicalOp,
      mapping: Vector[(Int, Int)],
      currentEstimate: Long,
  ): Option[(Vector[Int], PhysicalOp, Vector[(Int, Int)])] =
    if joined.size == ops.size then Some((joined, current, mapping))
    else
      val candidates = ops.indices.filterNot(joined.contains).flatMap { candidate =>
        edges
          .find(edge =>
            (edge.leftInput == candidate && joined.contains(edge.rightInput)) ||
              (edge.rightInput == candidate && joined.contains(edge.leftInput)),
          )
          .map(edge => (candidate, edge))
      }
      if candidates.isEmpty then None
      else
        val (candidate, edge) = candidates
          .lift(0)
          .map(first =>
            candidates.drop(1).foldLeft(first) {
              case ((bestCandidate, bestEdge), (candidate, edge)) =>
                val bestEstimate = estimates.lift(bestCandidate).flatten.getOrElse(Long.MaxValue)
                val candidateEstimate = estimates.lift(candidate).flatten.getOrElse(Long.MaxValue)
                val bestKey =
                  (math.max(currentEstimate, bestEstimate), bestEstimate, bestCandidate)
                val candidateKey =
                  (math.max(currentEstimate, candidateEstimate), candidateEstimate, candidate)
                if Ordering.Tuple3[Long, Long, Int].lt(candidateKey, bestKey) then
                  (candidate, edge)
                else (bestCandidate, bestEdge)
            },
          )
          .getOrElse((0, JoinEdge(0, 0, 0, 0)))
        val (joinedInput, joinedColumn, candidateColumn) =
          if edge.rightInput == candidate then (edge.leftInput, edge.leftColumn, edge.rightColumn)
          else (edge.rightInput, edge.rightColumn, edge.leftColumn)
        val leftKey = mapping.indexOf((joinedInput, joinedColumn))
        if leftKey < 0 then None
        else
          val nextMapping = mapping ++
            (0 until widths.lift(candidate).getOrElse(0))
              .filter(_ != candidateColumn)
              .map(column => (candidate, column))
              .toVector
          val nextOpt =
            for
              candidateOp <- ops.lift(candidate)
              candidateEstimate <- estimates.lift(candidate).flatten
            yield (
              // Ordered, not unordered: when the accumulated side estimates smaller than the
              // candidate, lowerJoin swaps so the smaller side stays the build (right) side.
              // joinUnordered would force a large candidate (for example a fact table joined
              // second) into the build position and regress those queries.
              ColumnLower.lowerJoin(
                current,
                candidateOp,
                JoinKey(leftKey),
                JoinKey(candidateColumn),
                None,
                false,
              ),
              candidateEstimate,
            )
          nextOpt.flatMap { case (next, candidateEstimate) =>
            growChain(
              ops,
              estimates,
              widths,
              edges,
              joined :+ candidate,
              next,
              nextMapping,
              math.max(currentEstimate, candidateEstimate),
            )
          }

  private def restoreChain(
      rebuilt: PhysicalOp,
      mapping: Vector[(Int, Int)],
      edges: Vector[JoinEdge],
      written: Vector[(Int, Int)],
      fields: Vector[Option[Vector[ColumnField]]],
  ): Option[PhysicalOp] =
    val writtenFields = written.flatMap { case (input, column) =>
      fields.lift(input).flatten.flatMap(_.lift(column))
    }
    if writtenFields.size != written.size then None
    else
      val spec = written.zip(writtenFields).map { case ((input, column), field) =>
        val at = mapping.indexOf((input, column))
        if at >= 0 then Some(Expr.Col(at) -> field.name)
        else
          edges
            .find(edge =>
              (edge.leftInput == input && edge.leftColumn == column) ||
                (edge.rightInput == input && edge.rightColumn == column),
            )
            .flatMap { edge =>
              val partner =
                if edge.leftInput == input then (edge.rightInput, edge.rightColumn)
                else (edge.leftInput, edge.leftColumn)
              val partnerAt = mapping.indexOf(partner)
              Option.when(partnerAt >= 0)(Expr.Col(partnerAt) -> field.name)
            }
      }
      if spec.exists(_.isEmpty) then None
      else
        WideLowering.fieldsOf(rebuilt).flatMap { joined =>
          val entries = spec.flatten.collect { case (Expr.Col(ordinal), name) => (ordinal, name) }
          if entries.size != spec.size then None
          else
            val restored = entries.map { case (ordinal, name) =>
              joined.lift(ordinal).map(field => field.copy(name = name))
            }
            if restored.exists(_.isEmpty) then None
            else
              Some(
                PhysicalOp.WideProject(
                  rebuilt,
                  Vector(
                    com.ewoodbury.scarlet.columnar.internal.NarrowPipeline.Step.Project(entries),
                  ),
                  restored.flatten,
                ),
              )
        }
