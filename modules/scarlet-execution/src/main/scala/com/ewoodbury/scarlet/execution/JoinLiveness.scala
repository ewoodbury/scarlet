package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.internal.NarrowPipeline.Step
import com.ewoodbury.scarlet.core.internal.SortKey
import com.ewoodbury.scarlet.execution.Executor.{Piece, Tree}

/**
 * Top-down liveness for joins. `required` is `None` when every output column may be read, or the
 * set of output ordinals a consumer actually reads. Walking a chain in reverse, each piece maps
 * the ordinals its consumer needs back to the ordinals its input must supply; anything that cannot
 * be mapped exactly (a `Compute`, a pair step, a set operation, a window) falls back to `None`, so
 * pruning never drops a column that might be read. A [[Tree.Join]] records the set it was reached
 * with in its `keep`, and [[ColumnJoin]] prunes the join inputs and emits only the kept output
 * ordinals, compacted in ascending order. Chains above a pruned join are rewritten to those
 * compact ordinals. A project output whose source was dropped is removed, and later pieces read
 * the surviving positions. A chain that cannot be rewritten keeps the full output.
 */
private[execution] object JoinLiveness:

  def annotate(tree: Tree): Tree = visit(tree, None)

  private def visit(tree: Tree, required: Option[Set[Int]]): Tree = tree match
    case Tree.Scan(_) => tree
    case Tree.Chain(input, pieces) =>
      val req = pieces.reverse.foldLeft(required)((acc, piece) => through(piece, acc))
      input match
        case _: Tree.Join => rewritten(input, pieces, req)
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

  /**
   * Passes `wanted` to the join only together with pieces rewritten onto the compact ordinals. An
   * empty set, or a piece that still names a dropped ordinal, keeps the full output: compacting
   * without that rewrite shifts the ordinals the pieces read.
   */
  private def rewritten(input: Tree, pieces: Vector[Piece], req: Option[Set[Int]]): Tree =
    req match
      case Some(wanted) if wanted.nonEmpty =>
        remapPieces(pieces, wanted) match
          case Some(remapped) => Tree.Chain(visit(input, Some(wanted)), remapped)
          case None => Tree.Chain(visit(input, None), pieces)
      case _ => Tree.Chain(visit(input, None), pieces)

  /**
   * Rewrites `pieces` so every ordinal they read from the join input names its position in the
   * compact output (`wanted` sorted), which `ColumnJoin` emits when it prunes. Pieces are walked
   * from the join upward. A project or a group produces a fresh schema, so later pieces read that
   * schema. A `Compute` or a pair step cannot be remapped safely, so the whole remap declines.
   * Project outputs whose sources are not in `wanted` are dropped; a later read of a dropped
   * position declines the remap.
   */
  private def remapPieces(pieces: Vector[Piece], wanted: Set[Int]): Option[Vector[Piece]] =
    val sorted = wanted.toVector.sorted
    def at(ordinal: Int): Int = sorted.indexOf(ordinal)
    remapFrom(pieces.toArray, 0, at)

  private val identityAt: Int => Int = ordinal => ordinal

  private def remapFrom(
      pieces: Array[Piece],
      index: Int,
      at: Int => Int,
  ): Option[Vector[Piece]] =
    if index >= pieces.length then Some(Vector.empty[Piece])
    else
      remapPiece(pieces(index), at).flatMap { (next, nextAt) =>
        remapFrom(pieces, index + 1, nextAt).map(rest => next +: rest)
      }

  private def remapPiece(piece: Piece, at: Int => Int): Option[(Piece, Int => Int)] = piece match
    case Piece.Limit(_, _) => Some((piece, at))
    case Piece.Sort(keys) =>
      remapKeys(keys, at).map(mapped => (Piece.Sort(mapped), at))
    case Piece.Top(keys, count) =>
      remapKeys(keys, at).map(mapped => (Piece.Top(mapped, count), at))
    case Piece.Group(key, measure, key2, distinct, textMin) =>
      remapGroup(key, measure, key2, distinct, textMin, at)
    case Piece.GroupList(keys, measures) =>
      if keys.exists(key => at(key) < 0) || measures.exists(measure => at(measure.source) < 0)
      then None
      else Some((Piece.GroupList(keys.map(at), measures.map(_.moved(at))), identityAt))
    case Piece.Narrow(steps) => remapSteps(steps.toArray, 0, at)
    case Piece.Pair(_) => None

  private def remapKeys(keys: Vector[SortKey], at: Int => Int): Option[Vector[SortKey]] =
    if keys.exists(key => at(key.ordinal) < 0) then None
    else Some(keys.map(key => key.copy(ordinal = at(key.ordinal))))

  private def remapGroup(
      key: Int,
      measure: Int,
      key2: Option[Int],
      distinct: Option[Int],
      textMin: Option[Int],
      at: Int => Int,
  ): Option[(Piece, Int => Int)] =
    val mappedKey2 = key2.map(at)
    val mappedDistinct = distinct.map(at)
    val mappedText = textMin.map(at)
    if at(key) < 0 || at(measure) < 0 || mappedKey2.exists(_ < 0) || mappedDistinct.exists(
        _ < 0,
      ) || mappedText.exists(_ < 0)
    then None
    else
      Some(
        (
          Piece.Group(at(key), at(measure), mappedKey2, mappedDistinct, mappedText),
          identityAt,
        ),
      )

  private def remapSteps(
      steps: Array[Step],
      index: Int,
      at: Int => Int,
  ): Option[(Piece, Int => Int)] =
    if index >= steps.length then Some((Piece.Narrow(Vector.empty), at))
    else
      steps(index) match
        case Step.Filter(column, compare) =>
          val mapped = at(column)
          if mapped < 0 then None
          else
            remapSteps(steps, index + 1, at).map { (next, outAt) =>
              (prepend(Step.Filter(mapped, compare), next), outAt)
            }
        case Step.Project(spec) =>
          remapProject(spec, at) match
            case None => None
            case Some((remapped, outAt)) =>
              remapSteps(steps, index + 1, outAt).map { (next, finalAt) =>
                (prepend(Step.Project(remapped), next), finalAt)
              }
        case Step.Compute(_, _) => None

  /**
   * Keeps project outputs whose sources survive `at`, in their original order. `outAt` maps an old
   * output position to its position in that shorter spec, or `-1` when the output was dropped.
   */
  private def remapProject(
      spec: Vector[(Int, String)],
      at: Int => Int,
  ): Option[(Vector[(Int, String)], Int => Int)] =
    val kept = spec.zipWithIndex.flatMap { case ((source, name), index) =>
      val mapped = at(source)
      if mapped < 0 then None else Some((mapped, name, index))
    }
    val remapped = kept.map { case (mapped, name, _) => (mapped, name) }
    if remapped.isEmpty || remapped.map(_._1).distinct.size != remapped.size then None
    else
      val place = kept.zipWithIndex.map { case ((_, _, old), neu) => old -> neu }.toMap
      val width = spec.size
      def outAt(ordinal: Int): Int =
        if ordinal >= 0 && ordinal < width then place.getOrElse(ordinal, -1) else -1
      Some((remapped, outAt))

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
