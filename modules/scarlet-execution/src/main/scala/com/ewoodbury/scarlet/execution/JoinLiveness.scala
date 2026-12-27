package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.internal.NarrowPipeline.Step
import com.ewoodbury.scarlet.execution.Executor.{Piece, Tree}

/**
 * Top-down liveness for joins. `required` is `None` when every output column may be read, or the
 * set of output ordinals a consumer actually reads. Walking a chain in reverse, each piece maps
 * the ordinals its consumer needs back to the ordinals its input must supply; anything that cannot
 * be mapped exactly (a `Compute`, a pair step, a set operation, a window) falls back to `None`, so
 * pruning never drops a column that might be read. A [[Tree.Join]] records the set it was reached
 * with in its `keep`, and [[ColumnJoin]] prunes the join inputs and emits only the kept output
 * ordinals, compacted in ascending order. Chains above a pruned join are rewritten to the compact
 * ordinals; a chain that cannot be rewritten keeps the full output.
 */
private[execution] object JoinLiveness:

  def annotate(tree: Tree): Tree = visit(tree, None)

  private def visit(tree: Tree, required: Option[Set[Int]]): Tree = tree match
    case Tree.Scan(_) => tree
    case Tree.Chain(input, pieces) =>
      val req = pieces.reverse.foldLeft(required)((acc, piece) => through(piece, acc))
      input match
        case join: Tree.Join if drops(join, req) =>
          req.flatMap(wanted => remapPieces(pieces, wanted)) match
            case Some(remapped) => Tree.Chain(visit(input, req), remapped)
            // Unremappable pieces keep the full join output: pruning without a remap would
            // shift the ordinals they read.
            case None => Tree.Chain(visit(input, None), pieces)
        case _ => Tree.Chain(visit(input, req), pieces)
    case Tree.Join(left, right, leftKey, rightKey, broadcast, outer, _) =>
      Tree.Join(
        visit(left, None),
        visit(right, None),
        leftKey,
        rightKey,
        broadcast,
        outer,
        required,
      )
    case Tree.Union(left, right) => Tree.Union(visit(left, None), visit(right, None))
    case Tree.Distinct(input) => Tree.Distinct(visit(input, None))
    case Tree.Intersect(left, right, all) =>
      Tree.Intersect(visit(left, None), visit(right, None), all)
    case Tree.Except(left, right, all) => Tree.Except(visit(left, None), visit(right, None), all)
    case Tree.Window(input, partitions, keys, calls, frame) =>
      Tree.Window(visit(input, None), partitions, keys, calls, frame)

  /** Whether `wanted` omits an output ordinal that is not the left join key. */
  private def drops(join: Tree.Join, wanted: Option[Set[Int]]): Boolean =
    wanted.exists(set =>
      (0 to set.maxOption.getOrElse(-1)).exists(ordinal =>
        !set(ordinal) && ordinal != join.leftKey,
      ),
    )

  /**
   * Rewrites `pieces` so every ordinal they read from the join input names its position in the
   * compact output (`wanted` sorted), which `ColumnJoin` emits when it prunes. Pieces are walked
   * from the join upward; a `Project` or a group produces a fresh schema, so the mapping resets to
   * the identity above it. A `Compute` or a pair step cannot be remapped safely, so the whole
   * remap declines and the join keeps the full output. Project sources the consumer never reads
   * map to compact ordinal 0: their values are dead by construction of `wanted`.
   */
  private def remapPieces(pieces: Vector[Piece], wanted: Set[Int]): Option[Vector[Piece]] =
    val sorted = wanted.toVector.sorted
    def compact(ordinal: Int): Int = math.max(0, sorted.indexOf(ordinal))
    remapFrom(pieces.toArray, 0, compact)

  private def remapFrom(pieces: Array[Piece], index: Int, at: Int => Int): Option[Vector[Piece]] =
    if index >= pieces.length then Some(Vector.empty[Piece])
    else
      remapPiece(pieces(index), at).flatMap { (next, reset) =>
        remapFrom(pieces, index + 1, if reset then (ordinal => ordinal) else at).map(rest =>
          next +: rest,
        )
      }

  private def remapPiece(piece: Piece, at: Int => Int): Option[(Piece, Boolean)] = piece match
    case Piece.Limit(_, _) => Some((piece, false))
    case Piece.Sort(keys) =>
      Some((Piece.Sort(keys.map(key => key.copy(ordinal = at(key.ordinal)))), false))
    case Piece.Top(keys, count) =>
      Some((Piece.Top(keys.map(key => key.copy(ordinal = at(key.ordinal))), count), false))
    case Piece.Group(key, measure, key2, distinct, textMin) =>
      Some(
        (
          Piece.Group(at(key), at(measure), key2.map(at), distinct.map(at), textMin.map(at)),
          true,
        ),
      )
    case Piece.GroupList(keys, measures) =>
      Some((Piece.GroupList(keys.map(at), measures.map(_.moved(at))), true))
    case Piece.Narrow(steps) => remapSteps(steps.toArray, 0, at)
    case Piece.Pair(_) => None

  private def remapSteps(
      steps: Array[Step],
      index: Int,
      at: Int => Int,
  ): Option[(Piece, Boolean)] =
    if index >= steps.length then Some((Piece.Narrow(Vector.empty), false))
    else
      steps(index) match
        case Step.Filter(column, compare) =>
          remapSteps(steps, index + 1, at).map { (next, reset) =>
            (prepend(Step.Filter(at(column), compare), next), reset)
          }
        case Step.Project(spec) =>
          // A project produces a fresh schema; steps after it read project output positions.
          // Sources the consumer never reads still appear in the spec, so a remap that folds
          // two of them onto one compact ordinal would duplicate a project ordinal: decline.
          val remapped = spec.map((source, name) => (at(source), name))
          if remapped.map(_._1).distinct.size != remapped.size then None
          else
            remapSteps(steps, index + 1, ordinal => ordinal).map { (next, _) =>
              (prepend(Step.Project(remapped), next), true)
            }
        case Step.Compute(_, _) => None

  private def prepend(step: Step, next: Piece): Piece = next match
    case Piece.Narrow(rest) => Piece.Narrow(step +: rest)
    case other => other

  private def through(piece: Piece, required: Option[Set[Int]]): Option[Set[Int]] = piece match
    case Piece.Limit(_, _) => required
    case Piece.Sort(keys) => required.map(_ ++ keys.map(_.ordinal))
    case Piece.Top(keys, _) => required.map(_ ++ keys.map(_.ordinal))
    case Piece.Group(key, measure, key2, distinct, textMin) =>
      Some(
        Set(key, measure) ++ key2 ++ distinct ++ textMin,
      )
    case Piece.GroupList(keys, measures) =>
      Some(keys.toSet ++ measures.map(_.source))
    case Piece.Pair(_) => None
    case Piece.Narrow(steps) =>
      steps.reverse.foldLeft(required) { (req, step) =>
        step match
          case Step.Filter(column, _) => req.map(_ + column)
          case Step.Project(spec) =>
            req match
              case None => Some(spec.map(_._1).toSet)
              case Some(wanted) => Some(wanted.flatMap(i => spec.lift(i).map(_._1)))
          case Step.Compute(_, _) => None
      }
