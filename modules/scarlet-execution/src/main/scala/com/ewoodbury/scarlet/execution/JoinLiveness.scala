package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.internal.NarrowPipeline.Step
import com.ewoodbury.scarlet.execution.Executor.{Piece, Tree}

/**
 * Top-down liveness for joins. `required` is `None` when every output column may be read, or the
 * set of output ordinals a consumer actually reads. Walking a chain in reverse, each piece maps
 * the ordinals its consumer needs back to the ordinals its input must supply; anything that cannot
 * be mapped exactly (a `Compute`, a pair step, a set operation, a window) falls back to `None`, so
 * pruning never drops a column that might be read. A [[Tree.Join]] records the set it was reached
 * with in its `keep`, and [[ColumnJoin]] prunes only the join inputs, restoring the full output
 * schema with all-null placeholders at pruned ordinals.
 */
private[execution] object JoinLiveness:

  def annotate(tree: Tree): Tree = visit(tree, None)

  private def visit(tree: Tree, required: Option[Set[Int]]): Tree = tree match
    case Tree.Scan(_) => tree
    case Tree.Chain(input, pieces) =>
      val req = pieces.reverse.foldLeft(required)((acc, piece) => through(piece, acc))
      Tree.Chain(visit(input, req), pieces)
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
