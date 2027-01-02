package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.internal.NarrowPipeline.Step
import com.ewoodbury.scarlet.core.internal.*
import com.ewoodbury.scarlet.execution.Executor.{JoinSides, Piece, Tree}

/**
 * Top-down liveness for joins. `required` is `None` when every output column may be read, or the
 * set of output ordinals a consumer actually reads. Walking a chain in reverse, each piece maps
 * the ordinals its consumer needs back to the ordinals its input must supply; anything that cannot
 * be mapped exactly (a pair step, a set operation) falls back to `None`, so pruning never drops a
 * column that might be read. A [[Tree.Join]] records the set it was reached with in its `keep`,
 * and [[ColumnJoin]] prunes the join inputs and emits only the kept output ordinals, compacted in
 * ascending order. Chains above a pruned join are rewritten to those compact ordinals. A project
 * output whose source was dropped is removed, and later pieces read the surviving positions. A
 * chain that cannot be rewritten keeps the full output.
 *
 * A window or a sort gets only the columns that it or a later piece reads.
 *
 * A join below a pruned join is pruned to what the upper one reads, so a column is not gathered
 * once for each join after its last use. A chain above a join also gives it more pairs of keys,
 * when its first filters compare one column of each side.
 */
private[execution] object JoinLiveness:

  def annotate(tree: Tree): Tree = visit(tree, None)

  /** [[annotate]] for a tree whose rows are only counted, so none of its columns is read. */
  def counted(tree: Tree): Tree = visit(tree, Some(Set.empty))

  private def visit(tree: Tree, required: Option[Set[Int]]): Tree = tree match
    case Tree.Scan(_) => tree
    case Tree.Chain(input, pieces) =>
      input match
        case join: Tree.Join =>
          val width = join.sides.names.map((left, right) => left.size + right.size - 1)
          val req = requiredBelow(pieces, width, required)
          rewritten(paired(join, pieces), pieces, width, req)
        case window: Tree.Window =>
          narrowed(window, pieces, required).getOrElse(Tree.Chain(visit(window, None), pieces))
        case _ => Tree.Chain(visit(input, None), beforeSort(input, pieces, required))
    case join: Tree.Join => visitJoin(join, required)
    case Tree.Union(left, right) => Tree.Union(visit(left, None), visit(right, None))
    case Tree.Distinct(input) => Tree.Distinct(visit(input, None))
    case Tree.Intersect(left, right, all) =>
      Tree.Intersect(visit(left, None), visit(right, None), all)
    case Tree.Except(left, right, all) => Tree.Except(visit(left, None), visit(right, None), all)
    case Tree.Window(input, partitions, keys, calls, frame) =>
      Tree.Window(visit(input, None), partitions, keys, calls, frame)

  /**
   * `window` over the columns that it or `pieces` read, and the pieces over what it then gives. A
   * window sorts and copies every column it gets, and a scan gives a place to every column of its
   * table. None when all are read, or when it is not known which are.
   */
  private def narrowed(
      window: Tree.Window,
      pieces: Vector[Piece],
      required: Option[Set[Int]],
  ): Option[Tree] =
    val Tree.Window(input, partitions, keys, calls, frame) = window
    for
      names <- namesOf(input)
      width = names.size
      total = width + calls.size
      wanted <- requiredBelow(pieces, Some(total), required)
      read = wanted.filter(_ < width) ++ partitions ++ keys.map(_.ordinal) ++
        calls.flatMap(call => WindowFn.source(call.fn))
      // The window has to know how many rows there are.
      kept = if read.isEmpty then Set(0) else read
      select <- selecting(names, kept)
      after <- remapPieces(pieces, Some(total), kept ++ Range(width, total))
    yield
      val at = kept.toVector.sorted.zipWithIndex.toMap
      val over = Tree.Window(
        visit(chained(input, select), None),
        partitions.map(at),
        keys.map(key => key.copy(ordinal = at(key.ordinal))),
        calls.map(call => call.copy(fn = WindowFn.moved(call.fn, at))),
        frame,
      )
      Tree.Chain(over, after)

  /** `pieces` with the columns that nothing reads any more dropped ahead of their first sort. */
  private def beforeSort(
      input: Tree,
      pieces: Vector[Piece],
      required: Option[Set[Int]],
  ): Vector[Piece] =
    val (first, rest) = pieces.span {
      case Piece.Sort(_) | Piece.Top(_, _) => false
      case _ => true
    }
    val found = for
      _ <- rest.headOption
      names <- namesOf(Tree.Chain(input, first))
      kept <- requiredBelow(rest, Some(names.size), required)
      select <- selecting(names, kept)
      after <- remapPieces(rest, Some(names.size), kept)
    yield fused(first, select) ++ after
    found.getOrElse(pieces)

  /** `pieces` and then `step`, in one pass with the last of them when that is a narrow one. */
  private def fused(pieces: Vector[Piece], step: Step): Vector[Piece] = pieces.lastOption match
    case Some(Piece.Narrow(steps)) => pieces.dropRight(1) :+ Piece.Narrow(steps :+ step)
    case _ => pieces :+ Piece.Narrow(Vector(step))

  /** A step that keeps the columns `kept` of `names`. None when those are all, or not in there. */
  private def selecting(names: Vector[String], kept: Set[Int]): Option[Step] =
    val spec = kept.toVector.sorted.flatMap(at => names.lift(at).map((at, _)))
    Option.when(spec.size == kept.size && spec.nonEmpty && spec.size < names.size) {
      Step.Project(spec)
    }

  private def chained(input: Tree, step: Step): Tree = input match
    case Tree.Chain(below, pieces) => Tree.Chain(below, fused(pieces, step))
    case _ => Tree.Chain(input, fused(Vector.empty, step))

  /** The names of the columns that `tree` gives, where no kinds are needed to tell. */
  private def namesOf(tree: Tree): Option[Vector[String]] = tree match
    case Tree.Scan(scan) => WideLowering.fieldsOf(scan).map(_.map(_.name))
    case Tree.Window(input, _, _, calls, _) => namesOf(input).map(_ ++ calls.map(_.name))
    case Tree.Chain(input, pieces) =>
      pieces.foldLeft(namesOf(input)) { (before, piece) =>
        piece match
          case Piece.Limit(_, _) | Piece.Sort(_) | Piece.Top(_, _) => before
          case Piece.Narrow(steps) =>
            before.map(steps.foldLeft(_) { (names, step) =>
              step match
                case Step.Filter(_, _) => names
                case Step.Project(spec) => spec.map(_._2)
                case Step.Compute(_, name) => names :+ name
            })
          case _ => None
      }
    case _ => None

  /** What each piece reads of its input, from the last piece back to the first. */
  private def requiredBelow(
      pieces: Vector[Piece],
      width: Option[Int],
      required: Option[Set[Int]],
  ): Option[Set[Int]] =
    val widths = pieces.scanLeft(width)((before, piece) => before.flatMap(widthAfter(piece, _)))
    pieces.zip(widths).reverse.foldLeft(required) { case (acc, (piece, before)) =>
      through(piece, before, acc)
    }

  /** The columns `piece` gives for `width` columns, when that does not need their kinds. */
  private def widthAfter(piece: Piece, width: Int): Option[Int] = piece match
    case Piece.Limit(_, _) | Piece.Sort(_) | Piece.Top(_, _) => Some(width)
    case Piece.Narrow(steps) => Some(steps.foldLeft(width)(widthAfterStep))
    case Piece.Unnest(_, keep, _) => Some(keep.size + 1)
    case Piece.Group(_, _, _, _, _) | Piece.GroupList(_, _) | Piece.Pair(_) => None

  private def widthAfterStep(width: Int, step: Step): Int = step match
    case Step.Filter(_, _) => width
    case Step.Project(spec) => spec.size
    case Step.Compute(_, _) => width + 1

  @SuppressWarnings(Array("org.wartremover.warts.MutableDataStructures"))
  private def operands(expr: ColumnExpr): Set[Int] =
    val found = Set.newBuilder[Int]
    val _ = ColumnExpr.mapOperands(
      expr,
      at =>
        val _ = found += at
        at,
    )
    found.result()

  /** A join that emits `required`, over inputs that emit what it reads. */
  private def visitJoin(join: Tree.Join, required: Option[Set[Int]]): Tree =
    val pruned = for
      wanted <- required
      if wanted.nonEmpty
      (leftNames, rightNames) <- join.sides.names
    yield
      val width = leftNames.size
      val others = join.sides.others
      def input(output: Int): Int =
        val at = output - width
        if at >= join.rightKey then at + 1 else at
      val leftNeed = wanted.filter(_ < width) + join.leftKey ++ others.map(_._1)
      val rightNeed = wanted.filter(_ >= width).map(input) + join.rightKey ++ others.map(_._2)
      val (left, leftAt, leftKept) = side(join.left, leftNames, leftNeed)
      val (right, rightAt, rightKept) = side(join.right, rightNames, rightNeed)
      val rightKey = rightAt(join.rightKey)
      val keep = wanted.map { output =>
        if output < width then leftAt(output)
        else
          val at = rightAt(input(output))
          leftKept.size + at - (if at > rightKey then 1 else 0)
      }
      join.copy(
        left = left,
        right = right,
        leftKey = leftAt(join.leftKey),
        rightKey = rightKey,
        keep = Some(keep),
        sides = JoinSides(
          Some((leftKept, rightKept)),
          others.map((l, r) => (leftAt(l), rightAt(r))),
        ),
      )
    pruned.getOrElse(
      join.copy(left = visit(join.left, None), right = visit(join.right, None), keep = required),
    )

  /**
   * One input of a join that reads only `need` of it, where each column then is, and its names.
   * Only a join, or steps over one, gives up columns here. A scan reads what the plan asked for.
   */
  private def side(
      tree: Tree,
      names: Vector[String],
      need: Set[Int],
  ): (Tree, Int => Int, Vector[String]) =
    val kept = need.toVector.sorted
    val chosen = kept.flatMap(names.lift)
    val legal = kept.size < names.size && chosen.size == kept.size
    lazy val at = kept.zipWithIndex.toMap
    tree match
      case join: Tree.Join if legal => (visitJoin(join, Some(need)), at, chosen)
      case Tree.Chain(input: Tree.Join, pieces) if legal && pieces.forall(narrow) =>
        val steps = pieces.collect { case Piece.Narrow(own) => own }.flatten
        val unlike = unlikeNames(chosen)
        val select = Step.Project(kept.zip(unlike))
        (visit(Tree.Chain(input, Vector(Piece.Narrow(steps :+ select))), None), at, unlike)
      case _ => (visit(tree, None), identityAt, names)

  /**
   * `names` with another name for each one that was there before, as when a query reads the same
   * column of two copies of a table. Every reader goes by position.
   */
  private def unlikeNames(names: Vector[String]): Vector[String] =
    if names.distinct.size == names.size then names
    else
      names.zipWithIndex.foldLeft(Vector.empty[String]) { case (before, (name, at)) =>
        val free = Iterator.iterate(name)(tried => s"$tried#$at").find { tried =>
          !before.contains(tried) && (tried == name || !names.contains(tried))
        }
        before :+ free.getOrElse(name)
      }

  private def narrow(piece: Piece): Boolean = piece match
    case Piece.Narrow(_) => true
    case _ => false

  /**
   * `join` with the pairs of columns, one from each input, that the first steps above it keep only
   * when they are equal, added to the pairs the plan already named. An outer join keeps rows that
   * such a filter has yet to see, so it has only the pairs it came with.
   */
  private def paired(join: Tree.Join, pieces: Vector[Piece]): Tree.Join =
    val found = for
      (leftNames, rightNames) <- join.sides.names
      if !join.outer
      case Piece.Narrow(all) <- pieces.headOption
    yield
      val width = leftNames.size
      val total = width + rightNames.size - 1
      val start = (Vector.tabulate(total)(Made.Joined(_)): Vector[Made], Vector.empty[(Int, Int)])
      val (_, pairs) = all.foldLeft(start) { case ((columns, pairs), step) =>
        step match
          case Step.Compute(expr, _) => (columns :+ Made.Computed(expr, columns), pairs)
          case Step.Project(spec) =>
            (spec.map((at, _) => columns.lift(at).getOrElse(Made.Unknown)), pairs)
          case Step.Filter(at, ColumnCompare(CompareOp.Eq, ColumnLiteral.Bool(true))) =>
            (columns, pairs ++ columns.lift(at).toVector.flatMap(equalSides(_, width)))
          case Step.Filter(_, _) => (columns, pairs)
      }
      pairs.distinct.map { (left, output) =>
        val right = output - width
        (left, if right >= join.rightKey then right + 1 else right)
      }
    val discovered = found.getOrElse(Vector.empty[(Int, Int)])
    join.copy(sides = join.sides.copy(others = (join.sides.others ++ discovered).distinct))

  /**
   * What a column above a join is: one that the join gave, or computed from the ones before it.
   */
  private enum Made:
    case Joined(at: Int)
    case Computed(expr: ColumnExpr, from: Vector[Made])
    case Unknown

  /**
   * The joined columns that are equal, one left of `width` and one right of it, wherever `made` is
   * true.
   */
  private def equalSides(made: Made, width: Int): Vector[(Int, Int)] = made match
    case Made.Computed(ColumnExpr.And(a, b), from) =>
      Vector(a, b).flatMap(from.lift(_)).flatMap(equalSides(_, width))
    case Made.Computed(ColumnExpr.Compare(CompareOp.Eq, a, b), from) =>
      (from.lift(a), from.lift(b)) match
        case (Some(Made.Joined(x)), Some(Made.Joined(y)))
            if (x min y) < width && (x max y) >= width =>
          Vector((x min y, x max y))
        case _ => Vector.empty[(Int, Int)]
    case _ => Vector.empty[(Int, Int)]

  /**
   * Passes `wanted` to the join only together with pieces rewritten onto the compact ordinals. An
   * empty set, or a piece that still names a dropped ordinal, keeps the full output: compacting
   * without that rewrite shifts the ordinals the pieces read.
   */
  private def rewritten(
      input: Tree,
      pieces: Vector[Piece],
      width: Option[Int],
      req: Option[Set[Int]],
  ): Tree =
    req match
      case Some(wanted) if wanted.nonEmpty =>
        remapPieces(pieces, width, wanted) match
          case Some(remapped) => Tree.Chain(visit(input, Some(wanted)), remapped)
          case None => Tree.Chain(visit(input, None), pieces)
      case _ => Tree.Chain(visit(input, None), pieces)

  /**
   * Rewrites `pieces` so every ordinal they read from the join input names its position in the
   * compact output (`wanted` sorted), which `ColumnJoin` emits when it prunes. Pieces are walked
   * from the join upward. A project or a group produces a fresh schema, so later pieces read that
   * schema. A `Compute` adds a column after the kept ones. A pair step declines the whole remap.
   * Project outputs whose sources are not in `wanted` are dropped; a later read of a dropped
   * position declines the remap.
   */
  private def remapPieces(
      pieces: Vector[Piece],
      width: Option[Int],
      wanted: Set[Int],
  ): Option[Vector[Piece]] =
    val sorted = wanted.toVector.sorted
    def at(ordinal: Int): Int = sorted.indexOf(ordinal)
    remapFrom(pieces.toArray, 0, Moved(at, width.map((_, sorted.size))))

  private val identityAt: Int => Int = ordinal => ordinal

  /**
   * Where each old ordinal is now, or -1, with the old and the new column count when a later
   * `Compute` needs them.
   */
  private final case class Moved(at: Int => Int, widths: Option[(Int, Int)])

  private val inPlace: Moved = Moved(identityAt, None)

  private def remapFrom(
      pieces: Array[Piece],
      index: Int,
      moved: Moved,
  ): Option[Vector[Piece]] =
    if index >= pieces.length then Some(Vector.empty[Piece])
    else
      remapPiece(pieces(index), moved).flatMap { (next, nextAt) =>
        remapFrom(pieces, index + 1, nextAt).map(rest => next +: rest)
      }

  private def remapPiece(piece: Piece, moved: Moved): Option[(Piece, Moved)] =
    val at = moved.at
    piece match
      case Piece.Limit(_, _) => Some((piece, moved))
      case Piece.Sort(keys) =>
        remapKeys(keys, at).map(mapped => (Piece.Sort(mapped), moved))
      case Piece.Top(keys, count) =>
        remapKeys(keys, at).map(mapped => (Piece.Top(mapped, count), moved))
      case Piece.Group(key, measure, key2, distinct, textMin) =>
        remapGroup(key, measure, key2, distinct, textMin, at)
      case Piece.GroupList(keys, measures) =>
        if keys.exists(key => at(key) < 0) || measures.exists(measure => at(measure.source) < 0)
        then None
        else Some((Piece.GroupList(keys.map(at), measures.map(_.moved(at))), inPlace))
      case Piece.Unnest(column, keep, outer) =>
        if at(column) < 0 || keep.exists(at(_) < 0) then None
        else Some((Piece.Unnest(at(column), keep.map(at), outer), inPlace))
      case Piece.Narrow(steps) => remapSteps(steps.toArray, 0, moved)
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
  ): Option[(Piece, Moved)] =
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
          inPlace,
        ),
      )

  private def remapSteps(
      steps: Array[Step],
      index: Int,
      moved: Moved,
  ): Option[(Piece, Moved)] =
    val at = moved.at
    if index >= steps.length then Some((Piece.Narrow(Vector.empty), moved))
    else
      steps(index) match
        case Step.Filter(column, compare) =>
          val mapped = at(column)
          if mapped < 0 then None
          else
            remapSteps(steps, index + 1, moved).map { (next, outAt) =>
              (prepend(Step.Filter(mapped, compare), next), outAt)
            }
        case Step.Project(spec) =>
          remapProject(spec, at) match
            case None => None
            case Some((remapped, outAt)) =>
              val widths = Some((spec.size, remapped.size))
              remapSteps(steps, index + 1, Moved(outAt, widths)).map { (next, finalAt) =>
                (prepend(Step.Project(remapped), next), finalAt)
              }
        case Step.Compute(expr, name) =>
          computed(expr, moved).flatMap { (placed, after) =>
            remapSteps(steps, index + 1, after).map { (next, finalAt) =>
              (prepend(Step.Compute(placed, name), next), finalAt)
            }
          }

  /** `expr` over the moved columns, and where every column is once it has added its own. */
  private def computed(expr: ColumnExpr, moved: Moved): Option[(ColumnExpr, Moved)] =
    if moved.eq(inPlace) then Some((expr, moved))
    else
      moved.widths.filter(_ => operands(expr).forall(moved.at(_) >= 0)).map { (before, now) =>
        def after(ordinal: Int): Int = if ordinal == before then now else moved.at(ordinal)
        (ColumnExpr.mapOperands(expr, moved.at), Moved(after, Some((before + 1, now + 1))))
      }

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
    if remapped.isEmpty then None
    else
      val place = kept.zipWithIndex.map { case ((_, _, old), neu) => old -> neu }.toMap
      val width = spec.size
      def outAt(ordinal: Int): Int =
        if ordinal >= 0 && ordinal < width then place.getOrElse(ordinal, -1) else -1
      Some((remapped, outAt))

  private def prepend(step: Step, next: Piece): Piece = next match
    case Piece.Narrow(rest) => Piece.Narrow(step +: rest)
    case other => other

  private def through(
      piece: Piece,
      width: Option[Int],
      required: Option[Set[Int]],
  ): Option[Set[Int]] = piece match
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
    case Piece.Unnest(column, keep, _) => Some(keep.toSet + column)
    case Piece.Narrow(steps) =>
      val widths = steps.scanLeft(width)((before, step) => before.map(widthAfterStep(_, step)))
      steps.zip(widths).reverse.foldLeft(required) { case (req, (step, before)) =>
        step match
          case Step.Filter(column, _) => req.map(_ + column)
          case Step.Project(spec) =>
            req match
              case None => Some(spec.map(_._1).toSet)
              case Some(wanted) => Some(wanted.flatMap(i => spec.lift(i).map(_._1)))
          case Step.Compute(expr, _) =>
            for
              wanted <- req
              added <- before
            yield wanted - added ++ operands(expr)
      }
