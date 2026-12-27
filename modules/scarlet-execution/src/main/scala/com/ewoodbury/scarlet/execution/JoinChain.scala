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
   * every leaf under them is joined. A `Rel.Project` between joins that only reorders, renames, or
   * drops columns is flattened through as well, composing its ordinals into the visible output.
   * Any hint, outer join, unknown estimate, or order no cheaper than written falls back to the
   * written-order build below.
   */
  private[execution] def chainJoin(
      rel: Rel.Join,
      sources: Vector[Plan[?]],
      physical: (Rel, Vector[Plan[?]]) => (Option[PhysicalOp], Vector[Plan[?]]),
  ): Option[(Option[PhysicalOp], Vector[Plan[?]])] =
    flattenJoin(rel)
      .filter { case (leaves, _, _, _) => leaves.size >= 3 }
      .flatMap { case (leaves, rawEdges, residuals, stages) =>
        lowerLeaves(leaves, sources, physical).flatMap { case (ops, rest) =>
          buildChain(ops, rawEdges, residuals, stages).map(joined => (Some(joined), rest))
        }
      }

  /**
   * A filter found between joins: its column is an ordinal of the joined output of leaves
   * `0..end`.
   */
  private final case class Residual(end: Int, column: Int, compare: ColumnCompare)

  /** The ordinals of a column-only project, or `None` when it computes, picks, or is not one. */
  private def columnOnlyOrdinals(rel: Rel): Option[Vector[Int]] = rel match
    case Rel.Project(_, spec, None) =>
      val ordinals = spec.map(_._1).collect { case Expr.Col(ordinal) if ordinal >= 0 => ordinal }
      Option.when(ordinals.size == spec.size)(ordinals)
    case _ => None

  /**
   * A project flattened through: its ordinals and output names, applied to the accumulated output
   * of `leafCount` leaves. Stages apply innermost first.
   */
  private type Stage = (Int, Vector[Int], Vector[String])

  private def flattenJoin(
      rel: Rel,
  ): Option[(Vector[Rel], Vector[(Int, Int)], Vector[Residual], Vector[Stage])] =
    rel match
      case Rel.Join(left, right, leftKey, rightKey, broadcast, outer, place, hint)
          if !outer && place == JoinPlace.Wide && broadcast.isEmpty && hint.isEmpty =>
        if right.isInstanceOf[Rel.Join] then None
        else
          flattenJoin(left).map { case (leaves, edges, residuals, stages) =>
            (leaves :+ right, edges :+ ((leftKey.ordinal, rightKey.ordinal)), residuals, stages)
          }
      case Rel.Filter(input, column, compare)
          if input.isInstanceOf[Rel.Join] || columnOnlyOrdinals(input).isDefined =>
        flattenJoin(input).map { case (leaves, edges, residuals, stages) =>
          (leaves, edges, residuals :+ Residual(leaves.size - 1, column, compare), stages)
        }
      case project: Rel.Project if project.input.isInstanceOf[Rel.Join] =>
        columnOnlyOrdinals(project) match
          case Some(ordinals) =>
            flattenJoin(project.input).map { case (leaves, edges, residuals, stages) =>
              (
                leaves,
                edges,
                residuals,
                stages :+ ((leaves.size, ordinals, project.spec.map(_._2))),
              )
            }
          case None =>
            Some(
              (
                Vector(project),
                Vector.empty[(Int, Int)],
                Vector.empty[Residual],
                Vector.empty[Stage],
              ),
            )
      case leaf if !leaf.isInstanceOf[Rel.Join] =>
        Some((Vector(leaf), Vector.empty[(Int, Int)], Vector.empty[Residual], Vector.empty[Stage]))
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
      stages: Vector[Stage],
  ): Option[PhysicalOp] =
    val fields = ops.map(op => WideLowering.fieldsOf(op))
    if fields.exists(_.isEmpty) then None
    else
      val widths = fields.map(_.map(_.size).getOrElse(0))
      val names = fields.map(_.getOrElse(Vector.empty[ColumnField]).map(_.name))
      applyStages(
        (0 until widths.lift(0).getOrElse(0))
          .map(column => (0, column, names.lift(0).flatMap(_.lift(column)).getOrElse("")))
          .toVector,
        1,
        stages,
      ).flatMap { initial =>
        replayEdges(rawEdges, widths, names, stages, 1, initial, Vector.empty).flatMap {
          case (written, edges) =>
            val estimates = ops.map(op => JoinCost.estimatedRows(op))
            if estimates.exists(_.isEmpty) then None
            else
              val values = estimates.map(_.getOrElse(Long.MaxValue))
              val writtenCost = orderCost(values, edges, ops.indices.toVector)
              bestOrder(values, edges)
                .filter { case (order, cost) =>
                  cost < writtenCost.getOrElse(Long.MaxValue) && order != ops.indices.toVector
                }
                .flatMap { case (order, _) =>
                  buildInOrder(ops, widths, edges, residuals, names, stages, order).flatMap {
                    case (rebuilt, mapping) => restoreChain(rebuilt, mapping, edges, written)
                  }
                }
                .orElse(
                  buildInOrder(ops, widths, edges, residuals, names, stages, ops.indices.toVector)
                    .flatMap { case (rebuilt, mapping) =>
                      restoreChain(rebuilt, mapping, edges, written)
                    },
                )
        }
      }

  /** A visible output column: its leaf and column, with the written output name. */
  private type WrittenColumn = (Int, Int, String)

  /** Applies every stage wrapping `leafCount` leaves to an accumulated output. */
  private def applyStages(
      accumulated: Vector[WrittenColumn],
      leafCount: Int,
      stages: Vector[Stage],
  ): Option[Vector[WrittenColumn]] =
    stages.filter(_._1 == leafCount).foldLeft(Option(accumulated)) {
      case (Some(current), (_, ordinals, stageNames)) =>
        (ordinals zip stageNames).foldLeft(Option(Vector.empty[WrittenColumn])) {
          case (Some(out), (ordinal, name)) =>
            current.lift(ordinal).map { case (leaf, column, _) => out :+ ((leaf, column, name)) }
          case (None, _) => None
        }
      case (None, _) => None
    }

  private def replayEdges(
      rawEdges: Vector[(Int, Int)],
      widths: Vector[Int],
      names: Vector[Vector[String]],
      stages: Vector[Stage],
      inputIndex: Int,
      accumulated: Vector[WrittenColumn],
      edges: Vector[JoinEdge],
  ): Option[(Vector[WrittenColumn], Vector[JoinEdge])] =
    if inputIndex >= widths.size then Some((accumulated, edges))
    else
      for
        raw <- rawEdges.lift(inputIndex - 1)
        width <- widths.lift(inputIndex)
        (leftKey, rightKey) = raw
        if leftKey >= 0 && leftKey < accumulated.size && rightKey >= 0 && rightKey < width
        (leftInput, leftColumn, _) <- accumulated.lift(leftKey)
        joined <- applyStages(
          accumulated ++
            (0 until width)
              .filter(_ != rightKey)
              .map(column =>
                (inputIndex, column, names.lift(inputIndex).flatMap(_.lift(column)).getOrElse("")),
              )
              .toVector,
          inputIndex + 1,
          stages,
        )
        next <- replayEdges(
          rawEdges,
          widths,
          names,
          stages,
          inputIndex + 1,
          joined,
          edges :+ JoinEdge(leftInput, leftColumn, inputIndex, rightKey),
        )
      yield next

  /** Joined-output mapping after leaves `0..end` in written order; join keys dropped as joined. */
  private def prefixAccumulated(
      edges: Vector[JoinEdge],
      widths: Vector[Int],
      names: Vector[Vector[String]],
      stages: Vector[Stage],
      end: Int,
  ): Option[Vector[WrittenColumn]] =
    applyStages(
      (0 until widths.lift(0).getOrElse(0))
        .map(column => (0, column, names.lift(0).flatMap(_.lift(column)).getOrElse("")))
        .toVector,
      1,
      stages,
    ).flatMap { initial =>
      (1 to end).foldLeft(Option(initial)) {
        case (Some(accumulated), inputIndex) =>
          val edge = edges.lift(inputIndex - 1)
          applyStages(
            accumulated ++
              (0 until widths.lift(inputIndex).getOrElse(0))
                .filter(column => edge.forall(_.rightColumn != column))
                .map(column =>
                  (
                    inputIndex,
                    column,
                    names.lift(inputIndex).flatMap(_.lift(column)).getOrElse(""),
                  ),
                )
                .toVector,
            inputIndex + 1,
            stages,
          )
        case (None, _) => None
      }
    }

  /** Estimated rows after joining two sides on a key: the unique-key bound, the larger side. */
  private def joinOutput(left: Long, right: Long): Long = math.max(left, right)

  private def orderCost(
      estimates: Vector[Long],
      edges: Vector[JoinEdge],
      order: Vector[Int],
  ): Option[Long] =
    order
      .drop(1)
      .foldLeft(
        Option((estimates.lift(order.headOption.getOrElse(0)).getOrElse(Long.MaxValue), 0L)),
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
            Some(
              (
                joinOutput(current, candidateEstimate.get),
                cost + joinOutput(current, candidateEstimate.get),
              ),
            )
        case (None, _) => None
      }
      .map(_._2)

  /**
   * The connected order minimizing total estimated intermediate rows, or `None` when no order
   * beats the written one. Chains are at most a handful of leaves, so all connected orders are
   * enumerated; ties keep the earliest found.
   */
  private def bestOrder(
      estimates: Vector[Long],
      edges: Vector[JoinEdge],
  ): Option[(Vector[Int], Long)] =
    def search(
        joined: Vector[Int],
        current: Long,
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
              estimates.lift(candidate).getOrElse(Long.MaxValue),
              cost,
              acc,
            )
          else
            val next = joinOutput(current, estimates.lift(candidate).getOrElse(Long.MaxValue))
            search(joined :+ candidate, next, cost + next, acc)
        }
    search(Vector.empty, 0L, 0L, None)

  private def buildInOrder(
      ops: Vector[PhysicalOp],
      widths: Vector[Int],
      edges: Vector[JoinEdge],
      residuals: Vector[Residual],
      names: Vector[Vector[String]],
      stages: Vector[Stage],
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
                    applyResidual(op, nextMapping, residual, edges, widths, names, stages).map {
                      filtered =>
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
      names: Vector[Vector[String]],
      stages: Vector[Stage],
  ): Option[PhysicalOp] =
    val prefix = prefixAccumulated(edges, widths, names, stages, residual.end)
    val (leaf, column) =
      prefix.flatMap(_.lift(residual.column)).map { case (l, c, _) => (l, c) }.getOrElse((-1, -1))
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
      written: Vector[WrittenColumn],
  ): Option[PhysicalOp] =
    val spec = written.map { case (input, column, name) =>
      val at = mapping.indexOf((input, column))
      if at >= 0 then Some(Expr.Col(at) -> name)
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
            Option.when(partnerAt >= 0)(Expr.Col(partnerAt) -> name)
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
