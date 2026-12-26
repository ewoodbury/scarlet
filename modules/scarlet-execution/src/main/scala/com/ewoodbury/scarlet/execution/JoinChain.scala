package com.ewoodbury.scarlet.execution
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

/** Selectivity-aware reorder of a left-deep chain of inner wide equi-joins. */
private[execution] object JoinChain:

  /**
   * Selectivity-aware reorder of a left-deep chain of inner wide equi-joins. Leaves lower in
   * written order, so each scan takes its own source; the lowered leaves then rebuild in the order
   * minimizing total estimated intermediate rows, projected back to the written output.
   * `Rel.Filter` nodes between joins are flattened through and their predicates re-applied once
   * every leaf under them is joined. Any hint, outer join, unknown estimate, or order no cheaper
   * than written falls back to the written-order build below.
   */
  private[execution] def chainJoin(
      rel: Rel.Join,
      sources: Vector[Plan[?]],
      physical: (Rel, Vector[Plan[?]]) => (Option[PhysicalOp], Vector[Plan[?]]),
  ): Option[(Option[PhysicalOp], Vector[Plan[?]])] =
    flattenJoin(rel)
      .filter { case (leaves, _, _) => leaves.size >= 3 }
      .flatMap { case (leaves, rawEdges, residuals) =>
        lowerLeaves(leaves, sources, physical).flatMap { case (ops, rest) =>
          buildChain(ops, rawEdges, residuals).map(joined => (Some(joined), rest))
        }
      }

  /**
   * A filter found between joins: its column is an ordinal of the joined output of leaves
   * `0..end`.
   */
  private final case class Residual(end: Int, column: Int, compare: ColumnCompare)

  private def flattenJoin(
      rel: Rel,
  ): Option[(Vector[Rel], Vector[(Int, Int)], Vector[Residual])] = rel match
    case Rel.Join(left, right, leftKey, rightKey, broadcast, outer, place, hint)
        if !outer && place == JoinPlace.Wide && broadcast.isEmpty && hint.isEmpty =>
      if right.isInstanceOf[Rel.Join] then None
      else
        flattenJoin(left).map { case (leaves, edges, residuals) =>
          (leaves :+ right, edges :+ ((leftKey.ordinal, rightKey.ordinal)), residuals)
        }
    case Rel.Filter(input, column, compare) if input.isInstanceOf[Rel.Join] =>
      flattenJoin(input).map { case (leaves, edges, residuals) =>
        (leaves, edges, residuals :+ Residual(leaves.size - 1, column, compare))
      }
    case leaf if !leaf.isInstanceOf[Rel.Join] =>
      Some(Vector(leaf), Vector.empty[(Int, Int)], Vector.empty[Residual])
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
      residuals: Vector[Residual],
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
        val estimates = ops.map(op =>
          JoinCost
            .estimatedRows(op)
            .map(rows => LeafEstimate(rows, JoinCost.knownRows(op).getOrElse(rows).max(rows))),
        )
        if estimates.exists(_.isEmpty) then None
        else
          val values = estimates.map(_.getOrElse(LeafEstimate(Long.MaxValue, Long.MaxValue)))
          val writtenCost = orderCost(values, edges, ops.indices.toVector)
          bestOrder(values, edges)
            .filter { case (order, cost) =>
              cost < writtenCost.getOrElse(Long.MaxValue) && order != ops.indices.toVector
            }
            .flatMap { case (order, _) =>
              buildInOrder(ops, widths, edges, residuals, order).flatMap {
                case (rebuilt, mapping) =>
                  restoreChain(rebuilt, mapping, edges, written, fields)
                    .orElse(
                      buildInOrder(ops, widths, edges, residuals, ops.indices.toVector).map(_._1),
                    )
              }
            }
            .orElse(
              buildInOrder(ops, widths, edges, residuals, ops.indices.toVector).map(_._1),
            )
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

  /** Joined-output mapping after leaves `0..end` in written order; join keys dropped as joined. */
  private def prefixAccumulated(
      edges: Vector[JoinEdge],
      widths: Vector[Int],
      end: Int,
  ): Vector[(Int, Int)] =
    (1 to end).foldLeft(
      (0 until widths.lift(0).getOrElse(0)).map(column => (0, column)).toVector,
    ) { case (accumulated, inputIndex) =>
      val edge = edges.lift(inputIndex - 1)
      accumulated ++
        (0 until widths.lift(inputIndex).getOrElse(0))
          .filter(column => edge.forall(_.rightColumn != column))
          .map(column => (inputIndex, column))
          .toVector
    }

  /** A leaf's post-filter row estimate and its unfiltered key domain. */
  private final case class LeafEstimate(rows: Long, domain: Long)

  private def selective(estimate: LeafEstimate): Boolean =
    estimate.domain > 0 && estimate.rows < estimate.domain / 4

  /**
   * Estimated rows after joining the accumulated set with a candidate leaf on a key. Shrinkage is
   * credited only when one side is selective (rows well below its unfiltered domain), dividing by
   * that selective side's own domain: `joined * candidate / divisor`, capped at the larger side.
   * When neither side is selective the old unique-key bound, the larger side, applies: dividing by
   * an unfiltered side's domain (just its row count) would estimate a many-to-many edge between
   * two unfiltered leaves on a low-cardinality key as shrinking to the smaller side. The divisor
   * is per edge, from the selective side, never the joined set's accumulated maximum domain.
   */
  private def joinOutput(joined: LeafEstimate, candidate: LeafEstimate): LeafEstimate =
    val divisor =
      if selective(candidate) then Some(candidate.domain)
      else if selective(joined) then Some(joined.domain)
      else None
    val rows = divisor match
      case Some(domain) =>
        math.min(
          math.max(joined.rows, candidate.rows),
          math.max(
            1L,
            math.round(joined.rows.toDouble * candidate.rows.toDouble / domain.toDouble),
          ),
        )
      case None => math.max(joined.rows, candidate.rows)
    LeafEstimate(rows, math.max(joined.domain, candidate.domain))

  private def orderCost(
      estimates: Vector[LeafEstimate],
      edges: Vector[JoinEdge],
      order: Vector[Int],
  ): Option[Long] =
    order
      .drop(1)
      .foldLeft(
        Option(
          (
            estimates
              .lift(order.headOption.getOrElse(0))
              .getOrElse(
                LeafEstimate(Long.MaxValue, Long.MaxValue),
              ),
            0L,
          ),
        ),
      ) {
        case (Some((current, cost)), candidate) =>
          val candidateEstimate = estimates.lift(candidate)
          if candidateEstimate.isEmpty then None
          else if !edges.exists(edge =>
              (edge.leftInput == candidate && order.contains(edge.rightInput)) ||
                (edge.rightInput == candidate && order.contains(edge.leftInput)),
            )
          then None
          else
            val next = joinOutput(current, candidateEstimate.get)
            Some((next, cost + next.rows))
        case (None, _) => None
      }
      .map(_._2)

  /**
   * The connected order minimizing total estimated intermediate rows, or `None` when no order
   * beats the written one. Chains are at most a handful of leaves, so all connected orders are
   * enumerated; ties keep the earliest found.
   */
  private def bestOrder(
      estimates: Vector[LeafEstimate],
      edges: Vector[JoinEdge],
  ): Option[(Vector[Int], Long)] =
    def search(
        joined: Vector[Int],
        current: LeafEstimate,
        cost: Long,
        best: Option[(Vector[Int], Long)],
    ): Option[(Vector[Int], Long)] =
      if joined.size == estimates.size then
        if best.exists(_._2 <= cost) then best else Some((joined, cost))
      else
        estimates.indices.filterNot(joined.contains).foldLeft(best) { (acc, candidate) =>
          val connectable =
            joined.isEmpty || edges.exists(edge =>
              (edge.leftInput == candidate && joined.contains(edge.rightInput)) ||
                (edge.rightInput == candidate && joined.contains(edge.leftInput)),
            )
          if !connectable then acc
          else if joined.isEmpty then
            search(
              joined :+ candidate,
              estimates.lift(candidate).getOrElse(LeafEstimate(Long.MaxValue, Long.MaxValue)),
              cost,
              acc,
            )
          else
            val next = joinOutput(
              current,
              estimates.lift(candidate).getOrElse(LeafEstimate(Long.MaxValue, Long.MaxValue)),
            )
            search(joined :+ candidate, next, cost + next.rows, acc)
        }
    search(Vector.empty, LeafEstimate(0L, 0L), 0L, None)

  private def buildInOrder(
      ops: Vector[PhysicalOp],
      widths: Vector[Int],
      edges: Vector[JoinEdge],
      residuals: Vector[Residual],
      order: Vector[Int],
  ): Option[(PhysicalOp, Vector[(Int, Int)])] =
    val first = order.headOption.flatMap(ops.lift)
    val startMapping =
      order.headOption.map(head =>
        (0 until widths.lift(head).getOrElse(0)).map(column => (head, column)).toVector,
      )
    for
      firstOp <- first
      start <- startMapping
      built <- order
        .drop(1)
        .foldLeft(
          Option((Vector(order.headOption.getOrElse(0)), firstOp, start, Vector.empty[Int])),
        ) {
          case (Some((joined, current, mapping, applied)), candidate) =>
            val edge = edges.find(edge =>
              (edge.leftInput == candidate && joined.contains(edge.rightInput)) ||
                (edge.rightInput == candidate && joined.contains(edge.leftInput)),
            )
            val (joinedInput, joinedColumn, candidateColumn) = edge match
              case Some(edge) if edge.rightInput == candidate =>
                (edge.leftInput, edge.leftColumn, edge.rightColumn)
              case Some(edge) => (edge.rightInput, edge.rightColumn, edge.leftColumn)
              case None => (-1, -1, -1)
            val leftKey = mapping.indexOf((joinedInput, joinedColumn))
            val candidateOp = ops.lift(candidate)
            if leftKey < 0 || candidateOp.isEmpty then None
            else
              val nextMapping = mapping ++
                (0 until widths.lift(candidate).getOrElse(0))
                  .filter(_ != candidateColumn)
                  .map(column => (candidate, column))
                  .toVector
              val nextJoined = joined :+ candidate
              val joinedOp = ColumnLower.lowerJoin(
                current,
                candidateOp.get,
                JoinKey(leftKey),
                JoinKey(candidateColumn),
                None,
                false,
              )
              val withResiduals = residuals.zipWithIndex.foldLeft(Option(joinedOp)) {
                case (Some(op), (residual, index)) =>
                  if applied.contains(index) || !(0 to residual.end).forall(nextJoined.contains)
                  then Some(op)
                  else
                    applyResidual(op, nextMapping, residual, edges, widths).map { filtered =>
                      // Mark applied by re-folding: applied set is tracked in the outer fold
                      // through `applied`, extended below via the returned marker.
                      filtered
                    }
                case (None, _) => None
              }
              // Recompute the applied set for the next step: every residual whose leaves are
              // all joined now is applied (or the build already failed).
              val nextApplied = residuals.indices.filter(index =>
                applied.contains(index) ||
                  (0 to residuals.lift(index).map(_.end).getOrElse(Int.MaxValue))
                    .forall(nextJoined.contains),
              )
              withResiduals.map(next => (nextJoined, next, nextMapping, nextApplied.toVector))
          case (None, _) => None
        }
    yield (built._2, built._3)

  private def applyResidual(
      current: PhysicalOp,
      mapping: Vector[(Int, Int)],
      residual: Residual,
      edges: Vector[JoinEdge],
      widths: Vector[Int],
  ): Option[PhysicalOp] =
    val prefix = prefixAccumulated(edges, widths, residual.end)
    val (leaf, column) = prefix.lift(residual.column).getOrElse((-1, -1))
    val at = mapping.indexOf((leaf, column))
    WideLowering.fieldsOf(current).flatMap { fields =>
      Option.when(
        at >= 0 && fields.lift(at).exists(field => residual.compare.allows(field.kind)),
      )(PhysicalOp.WideFilter(current, at, residual.compare))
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
