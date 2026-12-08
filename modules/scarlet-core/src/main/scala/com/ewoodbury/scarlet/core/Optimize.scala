package com.ewoodbury.scarlet.core

/**
 * Small rewrites on [[Rel]]. A filter moves under a project when that output column is one input
 * column. A project under another project drops columns the outer project does not read. A filter
 * on a join output moves to the side that owns the column; a right-side filter stays above a left
 * join. A filter on an aggregate key moves under the group; a filter on a measure stays above. A
 * filter moves under a compute when the predicate is not the new column; a filter on the computed
 * column stays above. A limit moves under a project or a compute, including a skip; a limit stays
 * above a filter, a sort, or a join. Adjacent limits fuse into one skip and one count. Adjacent
 * sorts with the same keys fuse into one sort. Adjacent distincts fuse into one distinct. A filter
 * moves under a sort, and a filter of a union moves to both arms; a filter of a distinct moves
 * under it; a filter stays above a limit. A project over a join keeps only the used columns and
 * the join keys on each side. A compute whose inputs are literals folds to a literal column. A
 * project that does not read a computed column drops that compute, including under a sort or a
 * limit, without moving the project below the sort. A filter that is always true is dropped. A
 * compute moves under a project, and under the join side that owns its operands when it cannot
 * throw, so a filter on a computed join column can reach that side.
 *
 * A group over an inner join reads only its key and measure columns, so the join drops the rest.
 *
 * There is no join reorder and no cost model. Unused group measures stay in place.
 */
object Optimize:

  def simplify(rel: Rel): Rel = rel match
    case Rel.Filter(Rel.Project(input, spec), column, compare) =>
      spec.lift(column) match
        case Some((source, _)) =>
          simplify(Rel.Project(Rel.Filter(input, source, compare), spec))
        case None =>
          dropTrueFilter(simplify(Rel.Project(input, spec)), column, compare)
    case Rel.Project(input, outer) =>
      simplify(input) match
        case Rel.Project(innerInput, inner) =>
          fuseProjects(innerInput, inner, outer) match
            case Some(fused) => simplify(fused)
            case None => Rel.Project(Rel.Project(innerInput, inner), outer)
        case join: Rel.Join =>
          prunedJoin(join, outer)
        // UNION ALL keeps every row, so each arm can drop the same columns. A Distinct, an
        // intersect, or an except compares whole tuples, so a project stays above those.
        case Rel.Union(left, right) =>
          simplify(Rel.Union(Rel.Project(left, outer), Rel.Project(right, outer)))
        // A project keeps row order, so it can drop below a sort that keeps every sort key. Only
        // do that when it lets the project prune a union all or a join under the sort.
        case Rel.Sort(inner @ (_: Rel.Union | _: Rel.Join), keys)
            if keys.forall(key => outer.exists(_._1 == key.ordinal)) =>
          val moved = keys.map(key => key.copy(ordinal = outer.indexWhere(_._1 == key.ordinal)))
          Rel.Sort(simplify(Rel.Project(inner, outer)), moved)
        // A compute always appends one column. If the project never reads that column, drop it.
        case Rel.Compute(inner, _, _)
            if width(inner)
              .exists(w => outer.forall((ordinal, _) => ordinal >= 0 && ordinal < w)) =>
          simplify(Rel.Project(inner, outer))
        case other =>
          dropUnreadUnder(other, outer.map(_._1).toSet) match
            case Some(pruned) => simplify(Rel.Project(pruned, outer))
            case None => Rel.Project(other, outer)
    case Rel.Filter(input, column, compare) =>
      simplify(input) match
        case Rel.Project(inner, spec) =>
          spec.lift(column) match
            case Some((source, _)) =>
              simplify(Rel.Project(Rel.Filter(inner, source, compare), spec))
            case None =>
              Rel.Filter(Rel.Project(inner, spec), column, compare)
        case join: Rel.Join =>
          pushedJoin(join, column, compare)
        case Rel.Aggregate(inner, keys, measures) =>
          pushedGroup(inner, keys, measures, column, compare)
        case Rel.Compute(inner, expr, name) =>
          width(inner) match
            case Some(innerWidth) if column >= 0 && column < innerWidth =>
              simplify(Rel.Compute(Rel.Filter(inner, column, compare), expr, name))
            case _ =>
              dropTrueFilter(Rel.Compute(inner, expr, name), column, compare)
        case Rel.Sort(inner, keys) =>
          simplify(Rel.Sort(Rel.Filter(inner, column, compare), keys))
        case Rel.Union(left, right) =>
          simplify(
            Rel.Union(
              Rel.Filter(left, column, compare),
              Rel.Filter(right, column, compare),
            ),
          )
        case Rel.Distinct(inner) =>
          simplify(Rel.Distinct(Rel.Filter(inner, column, compare)))
        case Rel.Except(left, right, all) =>
          simplify(
            Rel.Except(
              Rel.Filter(left, column, compare),
              Rel.Filter(right, column, compare),
              all,
            ),
          )
        case Rel.Intersect(left, right, all) =>
          simplify(
            Rel.Intersect(
              Rel.Filter(left, column, compare),
              Rel.Filter(right, column, compare),
              all,
            ),
          )
        case other => dropTrueFilter(other, column, compare)
    case Rel.Compute(input, expr, name) =>
      simplify(input) match
        // Only over a join, so the compute can go on to a join side. The two projects compose.
        case Rel.Project(inner, spec) if overJoin(inner) =>
          (width(inner), Pushable.remap(expr, ordinal => spec.lift(ordinal).map(_._1))) match
            case (Some(innerWidth), Some(moved)) if Pushable.freeName(inner, name) =>
              val outer = spec :+ (innerWidth -> name)
              simplify(Rel.Compute(inner, moved, name)) match
                case Rel.Project(below, innerSpec)
                    if outer.forall(o => innerSpec.isDefinedAt(o._1)) =>
                  Rel.Project(below, outer.map((ordinal, label) => innerSpec(ordinal)._1 -> label))
                case join: Rel.Join => Rel.Project(join, outer)
                case _ => foldCompute(Rel.Project(inner, spec), expr, name)
            case _ => foldCompute(Rel.Project(inner, spec), expr, name)
        case join: Rel.Join => pushedCompute(join, expr, name)
        case other => foldCompute(other, expr, name)
    case Rel.Aggregate(input, keys, measures) =>
      val simplified = simplify(input)
      prunedGroup(simplified, keys, measures).getOrElse(Rel.Aggregate(simplified, keys, measures))
    case Rel.Sort(input, keys) =>
      simplify(input) match
        case Rel.Sort(inner, innerKeys) if innerKeys == keys => Rel.Sort(inner, keys)
        case other => Rel.Sort(other, keys)
    case Rel.Limit(input, count, skip) =>
      simplify(input) match
        case Rel.Project(inner, spec) =>
          simplify(Rel.Project(Rel.Limit(inner, count, skip), spec))
        case Rel.Compute(inner, expr, name) =>
          simplify(Rel.Compute(Rel.Limit(inner, count, skip), expr, name))
        // Limit(Limit(x, c1, s1), c2, s2) keeps min(c2, max(0, c1 - s2)) rows after s1 + s2.
        // A sort between the two limits is left in place, so a re-sort is not skipped.
        case Rel.Limit(inner, innerCount, innerSkip)
            if count >= 0 && skip >= 0 && innerCount >= 0 && innerSkip >= 0 =>
          Rel.Limit(inner, fusedCount(innerCount, count, skip), fusedSkip(innerSkip, skip))
        case other => Rel.Limit(other, count, skip)
    case Rel.Join(left, right, leftKey, rightKey, broadcast, outer) =>
      Rel.Join(simplify(left), simplify(right), leftKey, rightKey, broadcast, outer)
    case Rel.Union(left, right) =>
      Rel.Union(simplify(left), simplify(right))
    case Rel.Distinct(input) =>
      simplify(input) match
        case Rel.Distinct(inner) => Rel.Distinct(inner)
        case other => Rel.Distinct(other)
    case Rel.Intersect(left, right, all) =>
      Rel.Intersect(simplify(left), simplify(right), all)
    case Rel.Except(left, right, all) =>
      Rel.Except(simplify(left), simplify(right), all)
    case Rel.Window(input, partitions, keys, calls, frame) =>
      Rel.Window(simplify(input), partitions, keys, calls, frame)
    case scan: Rel.Scan => scan

  private def pushedJoin(join: Rel.Join, column: Int, compare: ColumnCompare): Rel =
    val Rel.Join(left, right, leftKey, rightKey, broadcast, outer) = join
    (width(left), width(right)) match
      case (Some(leftWidth), Some(rightWidth))
          if column >= 0 && column < leftWidth &&
            rightKey.ordinal >= 0 && rightKey.ordinal < rightWidth =>
        simplify(
          Rel.Join(
            Rel.Filter(left, column, compare),
            right,
            leftKey,
            rightKey,
            broadcast,
            outer,
          ),
        )
      case (Some(leftWidth), Some(rightWidth))
          if !outer && column >= leftWidth &&
            rightKey.ordinal >= 0 && rightKey.ordinal < rightWidth =>
        rightOrdinal(column - leftWidth, rightKey.ordinal, rightWidth) match
          case Some(source) =>
            simplify(
              Rel.Join(
                left,
                Rel.Filter(right, source, compare),
                leftKey,
                rightKey,
                broadcast,
                outer,
              ),
            )
          case None => Rel.Filter(join, column, compare)
      case _ => Rel.Filter(join, column, compare)

  /**
   * A compute over a join moves to the side that owns every operand when it cannot throw (see
   * [[Pushable]]), so a filter on it can follow. The right side is used only for an inner join,
   * because an unmatched left row of an outer join would read a null right side.
   */
  private def pushedCompute(join: Rel.Join, expr: ColumnExpr, name: String): Rel =
    val Rel.Join(left, right, leftKey, rightKey, broadcast, outer) = join
    val stay = foldCompute(join, expr, name)
    (width(left), width(right), WideFields.knownRel(join)) match
      case (Some(lw), Some(rw), Some(fields))
          if rightKey.ordinal >= 0 && rightKey.ordinal < rw && unique(
            fields.map(_.name) :+ name,
          ) =>
        val onLeft = Pushable.remap(expr, o => Option.when(o >= 0 && o < lw)(o))
        val onRight =
          if outer then None
          else
            Pushable.remap(
              expr,
              o => if o < lw then None else rightOrdinal(o - lw, rightKey.ordinal, rw),
            )
        (onLeft, onRight) match
          case (Some(moved), _)
              if Pushable.safe(moved, left, literals(left)) && Pushable.freeName(left, name) =>
            val pushed =
              Rel.Join(Rel.Compute(left, moved, name), right, leftKey, rightKey, broadcast, outer)
            val spec = fields.indices.map(o => (if o < lw then o else o + 1) -> fields(o).name)
            simplify(Rel.Project(pushed, spec.toVector :+ (lw -> name)))
          case (_, Some(moved))
              if Pushable.safe(moved, right, literals(right)) && Pushable.freeName(right, name) =>
            simplify(
              Rel.Join(left, Rel.Compute(right, moved, name), leftKey, rightKey, broadcast, outer),
            )
          case _ => stay
      case _ => stay

  /**
   * A group over an inner join, or over a project of one, reads only its keys and measure columns,
   * so a project of those columns goes under it and can prune the join. Names and order are kept.
   */
  private def prunedGroup(input: Rel, keys: Vector[Int], measures: Vector[Measure]): Option[Rel] =
    val used = (keys ++ measures.map(measureColumn)).distinct.sorted
    WideFields.knownRel(input) match
      case Some(fields)
          if innerJoin(input) && used.forall(fields.isDefinedAt) && used.size < fields.size &&
            unique(used.map(fields(_).name)) =>
        val at = used.zipWithIndex.toMap
        val moved = measures.map {
          case Measure.Sum(c) => Measure.Sum(at(c))
          case Measure.Min(c) => Measure.Min(at(c))
          case Measure.Max(c) => Measure.Max(at(c))
          case Measure.Distinct(c) => Measure.Distinct(at(c))
          case Measure.Present(c) => Measure.Present(at(c))
        }
        val pruned = simplify(Rel.Project(input, used.map(o => o -> fields(o).name)))
        Some(Rel.Aggregate(pruned, keys.map(at), moved))
      case _ => None

  private def overJoin(rel: Rel): Boolean = rel match
    case _: Rel.Join => true
    case Rel.Project(input, _) => overJoin(input)
    case _ => false

  private def innerJoin(rel: Rel): Boolean = rel match
    case join: Rel.Join => !join.outer
    case Rel.Project(input, _) => innerJoin(input)
    case _ => false

  private def unique(names: Vector[String]): Boolean = names.distinct.size == names.size

  private def measureColumn(measure: Measure): Int = measure match
    case Measure.Sum(c) => c
    case Measure.Min(c) => c
    case Measure.Max(c) => c
    case Measure.Distinct(c) => c
    case Measure.Present(c) => c

  private def pushedGroup(
      input: Rel,
      keys: Vector[Int],
      measures: Vector[Measure],
      column: Int,
      compare: ColumnCompare,
  ): Rel =
    keys.lift(column) match
      case Some(source) =>
        simplify(Rel.Aggregate(Rel.Filter(input, source, compare), keys, measures))
      case None =>
        Rel.Filter(Rel.Aggregate(input, keys, measures), column, compare)

  private def prunedJoin(join: Rel.Join, outer: Vector[(Int, String)]): Rel =
    val Rel.Join(left, right, leftKey, rightKey, broadcast, isOuter) = join
    (width(left), width(right)) match
      case (Some(leftWidth), Some(rightWidth))
          if leftKey.ordinal >= 0 && leftKey.ordinal < leftWidth &&
            rightKey.ordinal >= 0 && rightKey.ordinal < rightWidth &&
            outer.forall((ordinal, _) => ordinal >= 0 && ordinal < leftWidth + rightWidth - 1) =>
        val usedLeft = usedJoinLeft(outer, leftWidth, leftKey.ordinal)
        val usedRight = usedJoinRight(outer, leftWidth, rightKey.ordinal, rightWidth)
        val leftKept = keptOrdinals(usedLeft, leftWidth)
        val rightKept = keptOrdinals(usedRight, rightWidth)
        if leftKept.size == leftWidth && rightKept.size == rightWidth then Rel.Project(join, outer)
        else
          val (newLeft, leftMap) = pruneInput(left, leftKept)
          val (newRight, rightMap) = pruneInput(right, rightKept)
          val newRightKey = rightMap(rightKey.ordinal)
          val newJoin = Rel.Join(
            newLeft,
            newRight,
            JoinKey(leftMap(leftKey.ordinal)),
            JoinKey(newRightKey),
            broadcast,
            isOuter,
          )
          val payload = rightKept.filter(ordinal => ordinal != rightKey.ordinal)
          val newOuter = outer.flatMap { (ordinal, name) =>
            if ordinal < leftWidth then leftMap.get(ordinal).map(source => (source, name))
            else
              rightOrdinal(ordinal - leftWidth, rightKey.ordinal, rightWidth).flatMap { source =>
                val index = payload.indexOf(source)
                if index >= 0 then Some((leftKept.size + index, name)) else None
              }
          }
          if newOuter.size != outer.size then Rel.Project(join, outer)
          else simplify(Rel.Project(newJoin, newOuter))
      case _ => Rel.Project(join, outer)

  private def usedJoinLeft(outer: Vector[(Int, String)], leftWidth: Int, leftKey: Int): Set[Int] =
    outer.collect { case (ordinal, _) if ordinal < leftWidth => ordinal }.toSet + leftKey

  private def usedJoinRight(
      outer: Vector[(Int, String)],
      leftWidth: Int,
      rightKey: Int,
      rightWidth: Int,
  ): Set[Int] =
    val fromOuter = outer.flatMap { (ordinal, _) =>
      if ordinal >= leftWidth then rightOrdinal(ordinal - leftWidth, rightKey, rightWidth)
      else None
    }.toSet
    fromOuter + rightKey

  private def keptOrdinals(used: Set[Int], inputWidth: Int): Vector[Int] =
    (0 until inputWidth).filter(used.contains).toVector

  private def pruneInput(input: Rel, kept: Vector[Int]): (Rel, Map[Int, Int]) =
    val remap = kept.zipWithIndex.toMap
    if kept.size == width(input).getOrElse(-1) then (input, remap)
    else (Rel.Project(input, kept.map(ordinal => ordinal -> s"c$ordinal")), remap)

  private def foldCompute(input: Rel, expr: ColumnExpr, name: String): Rel =
    literals(input).flatMap(cols => LiteralFold.expr(expr, cols)) match
      case Some(lit) =>
        expr match
          case ColumnExpr.Lit(current) if LiteralFold.same(current, lit) =>
            Rel.Compute(input, expr, name)
          case _ => Rel.Compute(input, ColumnExpr.Lit(lit), name)
      case None => Rel.Compute(input, expr, name)

  /**
   * Drops trailing unread computes, and trailing unread project columns, under a sort, limit, or
   * filter. Sort keys and filter columns stay in the needed set, so a used compute is kept. Output
   * ordinals of kept columns do not change, because only a trailing suffix is dropped.
   */
  private def dropUnreadUnder(rel: Rel, needed: Set[Int]): Option[Rel] = rel match
    case Rel.Sort(inner, keys) =>
      dropUnreadUnder(inner, needed ++ keys.map(_.ordinal)).map(pruned => Rel.Sort(pruned, keys))
    case Rel.Limit(inner, count, skip) =>
      dropUnreadUnder(inner, needed).map(pruned => Rel.Limit(pruned, count, skip))
    case Rel.Filter(inner, column, compare) =>
      dropUnreadUnder(inner, needed + column).map(pruned => Rel.Filter(pruned, column, compare))
    case Rel.Project(inner, spec) =>
      val used = needed.filter(ordinal => ordinal >= 0 && ordinal < spec.size)
      if used.nonEmpty && used.max + 1 < spec.size then
        Some(simplify(Rel.Project(inner, spec.take(used.max + 1))))
      else None
    case Rel.Compute(inner, _, _) =>
      width(inner) match
        case Some(w)
            if !needed.contains(w) && needed.forall(ordinal => ordinal >= 0 && ordinal < w) =>
          Some(dropUnreadUnder(inner, needed).getOrElse(inner))
        case _ => None
    case _ => None

  private def fusedSkip(innerSkip: Int, outerSkip: Int): Int =
    val sum = innerSkip.toLong + outerSkip.toLong
    if sum >= Int.MaxValue then Int.MaxValue else sum.toInt

  private def fusedCount(innerCount: Int, outerCount: Int, outerSkip: Int): Int =
    val remaining = innerCount.toLong - outerSkip.toLong
    if remaining <= 0 then 0
    else math.min(outerCount.toLong, remaining).toInt

  private def dropTrueFilter(input: Rel, column: Int, compare: ColumnCompare): Rel =
    val alwaysTrue =
      literals(input).flatMap(_.lift(column)).flatten.flatMap(LiteralFold.cellOf).exists { cell =>
        compare.matches(cell)
      }
    if alwaysTrue then input else Rel.Filter(input, column, compare)

  private def literals(rel: Rel): Option[Vector[Option[ColumnLiteral]]] = rel match
    case Rel.Scan(schema, _) => Some(Vector.fill(schema.fields.size)(None))
    case Rel.Filter(input, _, _) => literals(input)
    case Rel.Project(input, spec) =>
      literals(input).map(cols => spec.map((ordinal, _) => cols.lift(ordinal).flatten))
    case Rel.Compute(input, expr, _) =>
      literals(input).map(cols => cols :+ LiteralFold.expr(expr, cols))
    case Rel.Sort(input, _) => literals(input)
    case Rel.Limit(input, _, _) => literals(input)
    case Rel.Distinct(input) => literals(input)
    case other => width(other).map(size => Vector.fill(size)(None))

  private def rightOrdinal(joinedIndex: Int, droppedKey: Int, rightWidth: Int): Option[Int] =
    if joinedIndex < 0 || droppedKey < 0 || droppedKey >= rightWidth then None
    else
      val source = if joinedIndex < droppedKey then joinedIndex else joinedIndex + 1
      if source >= 0 && source < rightWidth then Some(source) else None

  private def width(rel: Rel): Option[Int] = rel match
    case Rel.Scan(schema, _) => Some(schema.fields.size)
    case Rel.Filter(input, _, _) => width(input)
    case Rel.Project(_, spec) => Some(spec.size)
    case Rel.Compute(input, _, _) => width(input).map(_ + 1)
    case Rel.Join(left, right, _, rightKey, _, _) =>
      for
        leftWidth <- width(left)
        rightWidth <- width(right)
        if rightKey.ordinal >= 0 && rightKey.ordinal < rightWidth
      yield leftWidth + rightWidth - 1
    case Rel.Aggregate(_, keys, measures) => Some(keys.size + 1 + measures.size)
    case Rel.Sort(input, _) => width(input)
    case Rel.Limit(input, _, _) => width(input)
    case Rel.Union(left, _) => width(left)
    case Rel.Distinct(input) => width(input)
    case Rel.Intersect(left, _, _) => width(left)
    case Rel.Except(left, _, _) => width(left)
    case Rel.Window(input, _, _, calls, _) => width(input).map(_ + calls.size)

  private def fuseProjects(
      input: Rel,
      inner: Vector[(Int, String)],
      outer: Vector[(Int, String)],
  ): Option[Rel] =
    val inRange = outer.forall((ordinal, _) => ordinal >= 0 && ordinal < inner.size)
    val needed = outer.map((ordinal, _) => ordinal).distinct.sorted
    if !inRange || needed.size >= inner.size then None
    else
      val remap = needed.zipWithIndex.toMap
      val newInner = needed.flatMap(inner.lift)
      val newOuter = outer.map((ordinal, name) => (remap(ordinal), name))
      Some(Rel.Project(Rel.Project(input, newInner), newOuter))
