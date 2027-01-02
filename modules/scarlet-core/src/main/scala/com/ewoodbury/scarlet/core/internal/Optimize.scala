package com.ewoodbury.scarlet.core.internal

import scala.annotation.tailrec

import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind}

/**
 * Small rewrites on [[Rel]]. A project over a project is one project: the outer expressions read
 * the inner ones, so an unread inner column is gone. A literal-only subtree folds to a literal.
 * `TRUE AND p`, `FALSE OR p`, a flipped `NOT` of a non-float compare, `NOT NOT p`, an identity
 * cast, and a one-element membership compare simplify first ([[ExprFold]]); a side that can raise
 * stays. A filter moves under a project when that output column is one input column, or when it is
 * a quiet column-versus-literal compare; a filter on any other computed column stays above. A
 * filter on a join output moves to the side that owns the column; a right-side filter stays above
 * a left join. A filter on an aggregate key moves under the group; a filter on a measure stays
 * above. A limit moves under a project, including a skip; a limit stays above a filter, a sort, or
 * a join. Adjacent limits fuse into one skip and one count. Adjacent sorts with the same keys fuse
 * into one sort. Adjacent distincts fuse into one distinct. A filter moves under a sort, and a
 * filter of a union moves to both arms; a filter of a distinct moves under it; a filter stays
 * above a limit. A project over a join keeps only the used columns and the join keys on each side.
 * A computed project column that reads one join side and cannot throw (see [[Pushable]]) moves
 * into that side, so a filter on it can follow; the right side only for an inner join. A project
 * drops unread trailing columns under a sort, a limit, or a filter, without moving below the sort.
 * A filter that is always true is dropped.
 *
 * A group over an inner join reads only its key and measure columns, so the join drops the rest.
 *
 * A project over a group drops the measures nothing reads.
 *
 * There is no join reorder and no cost model.
 */
private[scarlet] object Optimize:

  def simplify(rel: Rel): Rel = rel match
    // An element chain has no columns to prune, and its filter is a closure, not a compare.
    case Rel.ElemScan(_) => rel
    case Rel.FilterOpaque(input, fn, pick) => Rel.FilterOpaque(simplify(input), fn, pick)
    // A typed keys, values, mapValues, or mapIntKey is an element project. Its pick names the
    // output column, so no wide project rewrite applies; the rule recurses into the input like
    // every other node and keeps the spec and the pick.
    case Rel.Project(input, outer, Some(pick)) =>
      Rel.Project(simplify(input), outer, Some(pick))
    case Rel.Project(input, outer, None) if barrier(outer) =>
      Rel.Project(simplify(input), outer)
    case Rel.Project(Rel.Project(innerInput, inner, None), outer, None)
        if !barrier(inner) && outer.forall(o => readsWithin(o._1, inner.size)) =>
      simplify(
        Rel.Project(
          innerInput,
          outer.map((e, n) =>
            Expr.substitute(e, o => inner.lift(o).map(_._1).getOrElse(Expr.Col(o))) -> n,
          ),
        ),
      )
    case Rel.Project(input, outer, None) =>
      val known = WideFields.knownRel(input).getOrElse(Vector.empty[ColumnField])
      val spec = distinctColumns(outer, known)
      simplify(input) match
        case same if identity(same, spec) => same
        case kept @ Rel.Project(_, inner, None) if barrier(inner) => Rel.Project(kept, spec)
        case Rel.Project(innerInput, inner, None)
            if spec.forall(o => readsWithin(o._1, inner.size)) =>
          simplify(
            Rel.Project(
              innerInput,
              spec.map((e, n) =>
                Expr.substitute(e, o => inner.lift(o).map(_._1).getOrElse(Expr.Col(o))) -> n,
              ),
            ),
          )
        case join: Rel.Join => prunedJoin(join, spec)
        case unnest: Rel.Unnest => prunedUnnest(unnest, spec)
        // UNION ALL keeps every row, so each arm can drop the same columns. A Distinct, an
        // intersect, or an except compares whole tuples, so a project stays above those.
        case Rel.Union(left, right) =>
          simplify(Rel.Union(Rel.Project(left, spec), Rel.Project(right, spec)))
        // A project keeps row order, so it can drop below a sort that keeps every sort key. Only
        // do that when it lets the project prune a union all or a join under the sort.
        case Rel.Sort(inner @ (_: Rel.Union | _: Rel.Join), keys, None)
            if keys.forall(key => spec.exists(_._1 == Expr.Col(key.ordinal))) =>
          val moved =
            keys.map(key => key.copy(ordinal = spec.indexWhere(_._1 == Expr.Col(key.ordinal))))
          Rel.Sort(simplify(Rel.Project(inner, spec)), moved)
        case other =>
          val read = spec.flatMap(o => Expr.columns(o._1)).toSet
          dropUnreadUnder(other, read) match
            case Some(pruned) => simplify(Rel.Project(pruned, spec))
            case None =>
              dropUnreadMeasures(other, read) match
                case Some((pruned, at)) =>
                  val moved = spec.map((e, n) => Expr.substitute(e, o => Expr.Col(at(o))) -> n)
                  if identity(pruned, moved) then pruned else Rel.Project(pruned, moved)
                case None => Rel.Project(other, spec)
    case Rel.Filter(input, column, raw) =>
      val compare = ExprFold.tighten(raw)
      simplify(input) match
        case kept @ Rel.Project(_, spec, None) if barrier(spec) =>
          Rel.Filter(kept, column, compare)
        case Rel.Project(inner, spec, None) =>
          spec.lift(column) match
            case Some((Expr.Col(source), _)) =>
              simplify(Rel.Project(Rel.Filter(inner, source, compare), spec))
            case Some((expr, _)) =>
              val known = WideFields.knownRel(inner).getOrElse(Vector.empty[ColumnField])
              ExprFold.columnFilters(expr, compare, known) match
                case Some(found) =>
                  val filtered =
                    found.foldLeft(inner)((acc, one) => Rel.Filter(acc, one._1, one._2))
                  simplify(Rel.Project(filtered, spec))
                case None =>
                  pushedNecessary(inner, expr, known, compare) match
                    case Some(updated) =>
                      Rel.Filter(Rel.Project(simplify(updated), spec), column, compare)
                    case None => dropTrueFilter(Rel.Project(inner, spec), column, compare)
            case None => dropTrueFilter(Rel.Project(inner, spec), column, compare)
        case join: Rel.Join =>
          pushedJoin(join, column, compare)
        case Rel.Aggregate(inner, keys, measures, None) =>
          pushedGroup(inner, keys, measures, column, compare)
        case Rel.Sort(inner, keys, None) =>
          simplify(Rel.Sort(Rel.Filter(inner, column, compare), keys))
        // A partition key is the same in every row of its partition, so a filter on it either
        // keeps the whole partition or drops it. The window values of the kept partitions stay.
        case Rel.Window(inner, partitions, keys, calls, frame) if partitions.contains(column) =>
          simplify(
            Rel.Window(Rel.Filter(inner, column, compare), partitions, keys, calls, frame),
          )
        case stacked: Rel.Filter => pastFilters(stacked, column, compare)
        // Each element has the other columns of its row, so a test of those can run on the row.
        case Rel.Unnest(inner, list, keep, outer) if keep.isDefinedAt(column) =>
          val source = keep.lift(column).getOrElse(column)
          simplify(Rel.Unnest(Rel.Filter(inner, source, compare), list, keep, outer))
        case Rel.Union(left, right) =>
          simplify(
            Rel.Union(Rel.Filter(left, column, compare), Rel.Filter(right, column, compare)),
          )
        case Rel.Distinct(inner) =>
          simplify(Rel.Distinct(Rel.Filter(inner, column, compare)))
        case Rel.Except(left, right, all) =>
          simplify(
            Rel.Except(Rel.Filter(left, column, compare), Rel.Filter(right, column, compare), all),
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
    case Rel.Aggregate(input, keys, measures, kind) =>
      val simplified = simplify(input)
      if kind.isDefined then Rel.Aggregate(simplified, keys, measures, kind)
      else
        val group =
          prunedGroup(simplified, keys, measures).getOrElse(
            Rel.Aggregate(simplified, keys, measures, None),
          )
        JoinedGroup.below(group).getOrElse(group)
    case Rel.Sort(input, keys, kind) =>
      val simplified = simplify(input)
      if kind.isDefined then Rel.Sort(simplified, keys, kind)
      else
        simplified match
          case Rel.Sort(inner, innerKeys, None) if innerKeys == keys =>
            Rel.Sort(inner, keys, None)
          case other => Rel.Sort(other, keys, None)
    case Rel.Limit(input, count, skip) =>
      simplify(input) match
        case kept @ Rel.Project(_, spec, None) if barrier(spec) => Rel.Limit(kept, count, skip)
        case Rel.Project(inner, spec, None) =>
          simplify(Rel.Project(Rel.Limit(inner, count, skip), spec))
        // Limit(Limit(x, c1, s1), c2, s2) keeps min(c2, max(0, c1 - s2)) rows after s1 + s2.
        // A sort between the two limits is left in place, so a re-sort is not skipped.
        case Rel.Limit(inner, innerCount, innerSkip)
            if count >= 0 && skip >= 0 && innerCount >= 0 && innerSkip >= 0 =>
          Rel.Limit(inner, fusedCount(innerCount, count, skip), fusedSkip(innerSkip, skip))
        case other => Rel.Limit(other, count, skip)
    case join: Rel.Join =>
      join.copy(left = simplify(join.left), right = simplify(join.right))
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
    case Rel.Unnest(input, column, keep, outer) =>
      Rel.Unnest(simplify(input), column, keep, outer)
    case scan: Rel.Scan => scan

  /**
   * Appends `exprs` to every column of `input`, as one project, or `None` without known fields.
   */
  def appended(input: Rel, exprs: Vector[(Expr, String)]): Option[Rel] =
    WideFields.knownRel(input).map { fields =>
      Rel.Project(input, fields.zipWithIndex.map((f, o) => Expr.Col(o) -> f.name) ++ exprs)
    }

  /** True when `spec` reads every column of `input` in order under its own name. */
  private def identity(input: Rel, spec: Vector[(Expr, String)]): Boolean =
    WideFields.knownRel(input).exists { fields =>
      fields.size == spec.size &&
      spec.zip(fields).zipWithIndex.forall { case (((e, n), f), o) =>
        e == Expr.Col(o) && n == f.name
      }
    }

  /** A project holding an [[Expr.Opaque]] closure: no rewrite merges, moves, or prunes it. */
  private def barrier(spec: Vector[(Expr, String)]): Boolean =
    spec.exists(o => Expr.opaque(o._1) || Expr.userFunction(o._1))

  private def readsWithin(expr: Expr, size: Int): Boolean =
    Expr.within(expr, size)

  /**
   * A filter over other filters. It goes below them when it can go further than they did, and else
   * stays on top.
   */
  private def pastFilters(stacked: Rel.Filter, column: Int, compare: ColumnCompare): Rel =
    @tailrec
    def unstacked(
        rel: Rel,
        above: List[(Int, ColumnCompare)],
    ): (Rel, List[(Int, ColumnCompare)]) = rel match
      case Rel.Filter(inner, at, test) => unstacked(inner, (at, test) :: above)
      case base => (base, above)
    val (base, above) = unstacked(stacked, Nil)
    if above.contains((column, compare)) then stacked
    else
      simplify(Rel.Filter(base, column, compare)) match
        case Rel.Filter(_, `column`, `compare`) => dropTrueFilter(stacked, column, compare)
        case moved =>
          above.foldLeft(moved) { case (rel, (at, test)) => Rel.Filter(rel, at, test) }

  /** `expr` with constant booleans, flipped compares, identity casts, and literals folded. */
  private def folded(expr: Expr, fields: Vector[ColumnField]): Expr = ExprFold(expr, fields)

  /**
   * Fold each output, but keep a compute whose fold is a column this project already emits. A pure
   * column project cannot repeat an ordinal, and a mixed project cannot select one twice.
   */
  private def distinctColumns(
      spec: Vector[(Expr, String)],
      fields: Vector[ColumnField],
  ): Vector[(Expr, String)] =
    val foldedSpec = spec.map((expr, name) => folded(expr, fields) -> name)
    val (_, kept) =
      foldedSpec.zip(spec).foldLeft((Set.empty[Int], Vector.empty[(Expr, String)])) {
        case ((seen, acc), ((Expr.Col(ordinal), name), (original, _)))
            if seen.contains(ordinal) && original != Expr.Col(ordinal) =>
          (seen, acc :+ (original -> name))
        case ((seen, acc), ((Expr.Col(ordinal), name), _)) =>
          (seen + ordinal, acc :+ (Expr.Col(ordinal) -> name))
        case ((seen, acc), ((expr, name), _)) => (seen, acc :+ (expr -> name))
      }
    kept

  /**
   * The literal `expr` always yields over input literals `cols`.
   *
   * A side that does not fold is left unknown. [[LiteralFold]] would still decide `TRUE OR _` and
   * `FALSE AND _`, and [[dropTrueFilter]] would then delete the filter. That skips a divide by
   * zero on the unknown side, so an unknown side stays unknown.
   */
  private def valueOf(expr: Expr, cols: Vector[Option[ColumnLiteral]]): Option[ColumnLiteral] =
    expr match
      case Expr.Col(o) => cols.lift(o).flatten
      case Expr.Call(op, args) =>
        val parts = args.map(valueOf(_, cols))
        if parts.exists(_.isEmpty) then None else LiteralFold.expr(op, parts)
      case _: Expr.Opaque => None

  private def pushedJoin(join: Rel.Join, column: Int, compare: ColumnCompare): Rel =
    if join.place != JoinPlace.Wide then return Rel.Filter(join, column, compare)
    (width(join.left), width(join.right)) match
      case (Some(leftWidth), Some(rightWidth))
          if column >= 0 && column < leftWidth &&
            join.rightKey.ordinal >= 0 && join.rightKey.ordinal < rightWidth =>
        // A right row whose key fails the test has no partner that passes it.
        val right = partner(join, column).fold(join.right)(Rel.Filter(join.right, _, compare))
        simplify(join.copy(left = Rel.Filter(join.left, column, compare), right = right))
      case (Some(leftWidth), Some(rightWidth))
          if !join.outer && column >= leftWidth &&
            join.rightKey.ordinal >= 0 && join.rightKey.ordinal < rightWidth =>
        rightOrdinal(column - leftWidth, join.rightKey.ordinal, rightWidth) match
          case Some(source) =>
            simplify(join.copy(right = Rel.Filter(join.right, source, compare)))
          case None => Rel.Filter(join, column, compare)
      case _ => Rel.Filter(join, column, compare)

  /** The right key that is equal to the left key `column` in every pair, when stored alike. */
  private def partner(join: Rel.Join, column: Int): Option[Int] =
    def all(key: JoinKey): Vector[Int] = key.ordinal +: key.more
    all(join.leftKey).zip(all(join.rightKey)).collectFirst {
      case (left, right) if left == column && sameKind(join, left, right) => right
    }

  /** Not for floats, where a zero has two signs. */
  private def sameKind(join: Rel.Join, left: Int, right: Int): Boolean =
    val kinds =
      for
        one <- WideFields.knownRel(join.left).flatMap(_.lift(left))
        other <- WideFields.knownRel(join.right).flatMap(_.lift(right))
      yield one.kind == other.kind && !Expr.floating(one.kind)
    kinds.contains(true)

  /** A positive true test on a computed bool column. */
  private def keepsTrue(compare: ColumnCompare): Boolean = compare match
    case ColumnCompare(CompareOp.Eq, ColumnLiteral.Bool(true)) |
        ColumnCompare(CompareOp.Ne, ColumnLiteral.Bool(false)) =>
      true
    case _ => false

  /** True when `expr` cannot raise; decimal compares are allowed only at equal scale. */
  private def quiet(expr: Expr, fields: Vector[ColumnField]): Boolean = expr match
    case Expr.Col(_) => true
    case _: Expr.Opaque => false
    case Expr.Call(op, args) =>
      def kindAt(index: Int): Option[ColumnKind] = args.lift(index).flatMap(Expr.kind(_, fields))
      val safeCompare = op match
        case ColumnExpr.Compare(cmp, left, right) =>
          cmp != CompareOp.Like && cmp != CompareOp.Unlike &&
          ((kindAt(left), kindAt(right)) match
            case (Some(ColumnKind.Decimal(_, ls)), Some(ColumnKind.Decimal(_, rs))) => ls == rs
            case (Some(ColumnKind.Decimal(_, ds)), Some(ColumnKind.Int32)) => ds <= 9
            case (Some(ColumnKind.Int32), Some(ColumnKind.Decimal(_, ds))) => ds <= 9
            case (Some(ColumnKind.Decimal(_, _)), _) | (_, Some(ColumnKind.Decimal(_, _))) =>
              false
            case _ => true)
        case _: ColumnExpr.Lit | _: ColumnExpr.And | _: ColumnExpr.Or | _: ColumnExpr.Not |
            _: ColumnExpr.IsNull | _: ColumnExpr.IsTrue | _: ColumnExpr.Field |
            _: ColumnExpr.Element | _: ColumnExpr.Lookup | _: ColumnExpr.Size |
            _: ColumnExpr.HasElement | _: ColumnExpr.Slice =>
          true
        case _: ColumnExpr.UserCall => false
        case _ => false
      val argFields = args.indices.toVector.flatMap(index =>
        kindAt(index).map(kind => ColumnField(s"a$index", kind)),
      )
      safeCompare && args.forall(quiet(_, fields)) &&
      ColumnExpr.resultKind(op, argFields).isDefined

  /**
   * A necessary condition on the right side of an inner wide join for a quiet filter expression.
   * Pushing it can only drop right rows that no left row could keep true; the original filter
   * still runs above the join. Used for OR filters that mix both sides, such as TPC-H Q19.
   */
  private def pushedNecessary(
      inner: Rel,
      expr: Expr,
      known: Vector[ColumnField],
      compare: ColumnCompare,
  ): Option[Rel] =
    inner match
      case join: Rel.Join
          if keepsTrue(compare) && join.place == JoinPlace.Wide && !join.outer &&
            known.nonEmpty && quiet(expr, known) =>
        val Rel.Join(left, right, _, rightKey, _, _, _, _) = join
        (WideFields.knownRel(left), WideFields.knownRel(right)) match
          case (Some(lf), Some(rf)) if rightKey.ordinal >= 0 && rightKey.ordinal < rf.size =>
            val lw = lf.size
            val rw = rf.size
            def rightOnly(e: Expr): Option[Expr] =
              Expr.moved(
                e,
                o =>
                  if o >= lw then rightOrdinal(o - lw, rightKey.ordinal, rw)
                  else None,
              )
            def and(a: Expr, b: Expr): Expr =
              Expr.Call(ColumnExpr.And(0, 1), Vector(a, b))
            def or(a: Expr, b: Expr): Expr =
              Expr.Call(ColumnExpr.Or(0, 1), Vector(a, b))
            def need(e: Expr): Option[Expr] =
              rightOnly(e) match
                case Some(mapped)
                    if Expr.columns(mapped).nonEmpty &&
                      Pushable.safe(mapped, rf, None) =>
                  Some(mapped)
                case _ =>
                  e match
                    case Expr.Call(ColumnExpr.And(l, r), args) =>
                      (args.lift(l).flatMap(need), args.lift(r).flatMap(need)) match
                        case (Some(a), Some(b)) => Some(and(a, b))
                        case (Some(a), None) => Some(a)
                        case (None, Some(b)) => Some(b)
                        case _ => None
                    case Expr.Call(ColumnExpr.Or(l, r), args) =>
                      for
                        a <- args.lift(l).flatMap(need)
                        b <- args.lift(r).flatMap(need)
                      yield or(a, b)
                    case _ => None
            need(expr).flatMap { condition =>
              val base = rf.zipWithIndex.map((field, ordinal) => Expr.Col(ordinal) -> field.name)
              val name = Iterator
                .from(0)
                .map(n => "$q_filter" + "$" * n)
                .find(candidate => !rf.exists(_.name == candidate))
                .getOrElse("$q_filter")
              val withCond = Rel.Project(right, base :+ (condition -> name))
              val filtered = Rel.Filter(
                withCond,
                rw,
                ColumnCompare(CompareOp.Eq, ColumnLiteral.Bool(true)),
              )
              val restored = Rel.Project(filtered, base)
              Some(join.copy(right = simplify(restored)))
            }
          case _ => None
      case _ => None

  /**
   * Computed project columns that read only one join side and cannot throw move into that side as
   * appended columns, and the project reads them back. The right side is used only for an inner
   * join, because an unmatched left row of an outer join would read a null right side.
   */
  private def pushedComputes(join: Rel.Join, spec: Vector[(Expr, String)]): Option[Rel] =
    if join.place != JoinPlace.Wide then return None
    val Rel.Join(left, right, _, rightKey, _, outer, _, _) = join
    (WideFields.knownRel(left), WideFields.knownRel(right)) match
      case (Some(lf), Some(rf)) if rightKey.ordinal >= 0 && rightKey.ordinal < rf.size =>
        val (lw, rw) = (lf.size, rf.size)
        def side(expr: Expr, onLeft: Boolean): Option[Expr] = expr match
          case call: Expr.Call if Expr.columns(call).nonEmpty =>
            if onLeft then Expr.moved(call, o => Option.when(o >= 0 && o < lw)(o))
            else if outer then None
            else
              Expr.moved(
                call,
                o => if o < lw then None else rightOrdinal(o - lw, rightKey.ordinal, rw),
              )
          case _ => None
        def free(names: Vector[String], name: String) = !names.contains(name)
        val (leftAdd, rightAdd, refs) = spec.foldLeft(
          (
            Vector.empty[(Expr, String)],
            Vector.empty[(Expr, String)],
            Vector.empty[Either[Expr, (Boolean, Int)]],
          ),
        ) { case ((la, ra, rs), (expr, name)) =>
          side(expr, true).filter(e =>
            Pushable.safe(e, lf, literals(left)) && free(lf.map(_.name) ++ la.map(_._2), name),
          ) match
            case Some(moved) =>
              (la :+ (moved -> name), ra, rs :+ Right[Expr, (Boolean, Int)]((true, la.size)))
            case None =>
              side(expr, false).filter(e =>
                Pushable.safe(e, rf, literals(right)) && free(rf.map(_.name) ++ ra.map(_._2), name),
              ) match
                case Some(moved) =>
                  (la, ra :+ (moved -> name), rs :+ Right[Expr, (Boolean, Int)]((false, ra.size)))
                case None => (la, ra, rs :+ Left[Expr, (Boolean, Int)](expr))
        }
        if leftAdd.isEmpty && rightAdd.isEmpty then None
        else
          val shift = leftAdd.size
          val newSpec = refs.zip(spec).map {
            case (Right((true, k)), (_, name)) => Expr.Col(lw + k) -> name
            case (Right((false, k)), (_, name)) => Expr.Col(lw + shift + rw - 1 + k) -> name
            case (Left(expr), (_, name)) =>
              Expr.substitute(expr, o => Expr.Col(if o < lw then o else o + shift)) -> name
          }
          for
            newLeft <- if leftAdd.isEmpty then Some(left) else appended(left, leftAdd)
            newRight <- if rightAdd.isEmpty then Some(right) else appended(right, rightAdd)
          yield Rel.Project(join.copy(left = newLeft, right = newRight), newSpec)
      case _ => None

  /**
   * A group over a wide join, or over a project of one, reads only its keys and measure columns,
   * so a project of those columns goes under it and can prune unread join payloads. Pruning a left
   * join's unread right columns keeps the join key and every unmatched left row. Names and order
   * are kept.
   */
  private def prunedGroup(input: Rel, keys: Vector[Int], measures: Vector[Measure]): Option[Rel] =
    val read = (keys ++ measures.map(_.source)).distinct.sorted
    // A count reads no column, and a project has to have one: the first of the narrowest.
    val used =
      if read.isEmpty then WideFields.knownRel(input).flatMap(narrowest).toVector else read
    WideFields.knownRel(input) match
      case Some(fields) if prunableJoin(input) && used.size < fields.size =>
        val chosen = used.flatMap(o => fields.lift(o).map(o -> _.name))
        if chosen.size == used.size && unique(chosen.map(_._2)) then
          val at = used.zipWithIndex.toMap
          val pruned = simplify(Rel.Project(input, chosen.map((o, n) => Expr.Col(o) -> n)))
          Some(Rel.Aggregate(pruned, keys.map(at), measures.map(_.moved(at))))
        else None
      case _ => None

  private def narrowest(fields: Vector[ColumnField]): Option[Int] =
    fields.zipWithIndex
      .minByOption { (field, _) =>
        field.kind match
          case ColumnKind.Int32 | ColumnKind.Date | ColumnKind.Bool => 0
          case ColumnKind.Int64 => 1
          case _ => 2
      }
      .map(_._2)

  private def prunableJoin(rel: Rel): Boolean = rel match
    case join: Rel.Join => join.place == JoinPlace.Wide
    case Rel.Project(input, _, None) => prunableJoin(input)
    case _ => false

  private def unique(names: Vector[String]): Boolean = names.distinct.size == names.size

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

  private def prunedJoin(join: Rel.Join, outer: Vector[(Expr, String)]): Rel =
    pushedComputes(join, outer) match
      case Some(Rel.Project(moved: Rel.Join, spec, None)) =>
        simplify(
          Rel.Project(
            moved.copy(left = simplify(moved.left), right = simplify(moved.right)),
            spec,
          ),
        )
      case _ => prunedColumns(join, outer)

  private def prunedColumns(join: Rel.Join, outer: Vector[(Expr, String)]): Rel =
    if join.place != JoinPlace.Wide then return Rel.Project(join, outer)
    val Rel.Join(left, right, leftKey, rightKey, _, _, _, _) = join
    val read = outer.flatMap(o => Expr.columns(o._1)).toSet
    (width(left), width(right)) match
      case (Some(leftWidth), Some(rightWidth))
          if leftKey.ordinal >= 0 && leftKey.ordinal < leftWidth &&
            rightKey.ordinal >= 0 && rightKey.ordinal < rightWidth &&
            read.forall(ordinal => ordinal >= 0 && ordinal < leftWidth + rightWidth - 1) =>
        val usedLeft = read.filter(_ < leftWidth) + leftKey.ordinal ++ leftKey.more
        val usedRight = read.flatMap { ordinal =>
          if ordinal >= leftWidth then
            rightOrdinal(ordinal - leftWidth, rightKey.ordinal, rightWidth)
          else None
        } + rightKey.ordinal ++ rightKey.more
        val leftKept = keptOrdinals(usedLeft, leftWidth)
        val rightKept = keptOrdinals(usedRight, rightWidth)
        if leftKept.size == leftWidth && rightKept.size == rightWidth then Rel.Project(join, outer)
        else
          val (newLeft, leftMap) = pruneInput(left, leftKept)
          val (newRight, rightMap) = pruneInput(right, rightKept)
          val newJoin = join.copy(
            left = newLeft,
            right = newRight,
            leftKey = leftKey.moved(leftMap),
            rightKey = rightKey.moved(rightMap),
          )
          val payload = rightKept.filter(ordinal => ordinal != rightKey.ordinal)
          def at(ordinal: Int): Option[Int] =
            if ordinal < leftWidth then leftMap.get(ordinal)
            else
              rightOrdinal(ordinal - leftWidth, rightKey.ordinal, rightWidth).flatMap { source =>
                val index = payload.indexOf(source)
                Option.when(index >= 0)(leftKept.size + index)
              }
          val newOuter = outer.flatMap((expr, name) => Expr.moved(expr, at).map(_ -> name))
          if newOuter.size != outer.size then Rel.Project(join, outer)
          else simplify(Rel.Project(newJoin, newOuter))
      case _ => Rel.Project(join, outer)

  /** Repeats only the columns that `spec` reads, and reads only those and the list. */
  private def prunedUnnest(unnest: Rel.Unnest, spec: Vector[(Expr, String)]): Rel =
    val Rel.Unnest(input, list, keep, outer) = unnest
    val used = spec.flatMap(o => Expr.columns(o._1)).toSet
    val places = keep.indices.filter(used.contains).toVector
    val kept = places.flatMap(keep.lift(_))
    val needed = keptOrdinals(kept.toSet + list, width(input).getOrElse(0))
    if kept.size == keep.size && width(input).contains(needed.size) then Rel.Project(unnest, spec)
    else if used.exists(o => o < 0 || o > keep.size) || !needed.contains(list) then
      Rel.Project(unnest, spec)
    else
      val (pruned, at) = pruneInput(input, needed)
      val small = Rel.Unnest(simplify(pruned), at(list), kept.map(at), outer)
      def moved(o: Int): Int = if o == keep.size then kept.size else places.indexOf(o)
      Rel.Project(small, spec.map((e, n) => Expr.substitute(e, o => Expr.Col(moved(o))) -> n))

  private def keptOrdinals(used: Set[Int], inputWidth: Int): Vector[Int] =
    (0 until inputWidth).filter(used.contains).toVector

  private def pruneInput(input: Rel, kept: Vector[Int]): (Rel, Map[Int, Int]) =
    val remap = kept.zipWithIndex.toMap
    if kept.size == width(input).getOrElse(-1) then (input, remap)
    else (Rel.Project(input, kept.map(ordinal => Expr.Col(ordinal) -> s"c$ordinal")), remap)

  /**
   * Drops trailing unread project columns under a sort, limit, or filter. Sort keys and filter
   * columns stay in the needed set. Output ordinals of kept columns do not change, because only a
   * trailing suffix is dropped.
   */
  private def dropUnreadUnder(rel: Rel, needed: Set[Int]): Option[Rel] = rel match
    case Rel.Sort(inner, keys, None) =>
      dropUnreadUnder(inner, needed ++ keys.map(_.ordinal)).map(pruned =>
        Rel.Sort(pruned, keys, None),
      )
    case Rel.Limit(inner, count, skip) =>
      dropUnreadUnder(inner, needed).map(pruned => Rel.Limit(pruned, count, skip))
    case Rel.Filter(inner, column, compare) =>
      dropUnreadUnder(inner, needed + column).map(pruned => Rel.Filter(pruned, column, compare))
    case Rel.Project(_, spec, None) if barrier(spec) => None
    case Rel.Project(inner, spec, None) =>
      val used = needed.filter(ordinal => ordinal >= 0 && ordinal < spec.size)
      used
        .reduceOption(math.max)
        .filter(_ + 1 < spec.size)
        .map(top => simplify(Rel.Project(inner, spec.take(top + 1))))
    case _ => None

  /**
   * Drops the group measures that neither `needed` nor a filter or sort over the group reads. The
   * second result moves an output ordinal to its place in the smaller output.
   */
  private def dropUnreadMeasures(rel: Rel, needed: Set[Int]): Option[(Rel, Int => Int)] = rel match
    case Rel.Sort(inner, keys, None) =>
      dropUnreadMeasures(inner, needed ++ keys.map(_.ordinal)).map((pruned, at) =>
        (Rel.Sort(pruned, keys.map(key => key.copy(ordinal = at(key.ordinal))), None), at),
      )
    case Rel.Limit(inner, count, skip) =>
      dropUnreadMeasures(inner, needed).map((pruned, at) => (Rel.Limit(pruned, count, skip), at))
    case Rel.Filter(inner, column, compare) =>
      dropUnreadMeasures(inner, needed + column).map((pruned, at) =>
        (Rel.Filter(pruned, at(column), compare), at),
      )
    case Rel.Aggregate(inner, keys, measures, None) =>
      val first = keys.size + 1
      for
        shown <- emitted(rel, inner, measures)
        kept = shown.indices.filter(index => needed.contains(first + index)).toVector
        if kept.size < measures.size
        smaller = Rel.Aggregate(inner, keys, kept.flatMap(shown.lift(_)), None)
        fields <- WideFields.knownRel(smaller)
        if fields.size == first + kept.size
      yield (smaller, (o: Int) => if o < first then o else first + kept.indexOf(o - first))
    case _ => None

  /** The measures of `group` that have an output column: a kernel leaves out the sum of a text. */
  private def emitted(group: Rel, input: Rel, measures: Vector[Measure]): Option[Vector[Measure]] =
    for
      fields <- WideFields.knownRel(group)
      from <- WideFields.knownRel(input)
      keys <- group match
        case Rel.Aggregate(_, keys, _, _) => Some(keys.size)
        case _ => None
      text = (at: Int) => from.lift(at).exists(_.kind == ColumnKind.Utf8)
      shown <- Vector(
        measures,
        measures.filter {
          case Measure.Sum(at) => !text(at)
          case _ => true
        },
      ).find(found => fields.size == keys + 1 + found.size)
    yield shown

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
    case Rel.Project(input, spec, None) =>
      literals(input).map(cols => spec.map((expr, _) => valueOf(expr, cols)))
    case Rel.Sort(input, _, _) => literals(input)
    case Rel.Limit(input, _, _) => literals(input)
    case Rel.Distinct(input) => literals(input)
    case other => width(other).map(size => Vector.fill(size)(None))

  private[scarlet] def rightOrdinal(
      joinedIndex: Int,
      droppedKey: Int,
      rightWidth: Int,
  ): Option[Int] =
    if joinedIndex < 0 || droppedKey < 0 || droppedKey >= rightWidth then None
    else
      val source = if joinedIndex < droppedKey then joinedIndex else joinedIndex + 1
      if source >= 0 && source < rightWidth then Some(source) else None

  private def width(rel: Rel): Option[Int] = rel match
    case Rel.Scan(schema, _) => Some(schema.fields.size)
    case Rel.ElemScan(_) => None
    case Rel.FilterOpaque(input, _, _) => width(input)
    case Rel.Filter(input, _, _) => width(input)
    case Rel.Project(_, _, Some(_)) => None
    case Rel.Project(_, spec, None) => Some(spec.size)
    case Rel.Join(left, right, _, rightKey, _, _, JoinPlace.Wide, _) =>
      for
        leftWidth <- width(left)
        rightWidth <- width(right)
        if rightKey.ordinal >= 0 && rightKey.ordinal < rightWidth
      yield leftWidth + rightWidth - 1
    case _: Rel.Join => None
    case Rel.Aggregate(_, _, _, Some(_)) => None
    case Rel.Aggregate(_, keys, measures, None) => Some(keys.size + 1 + measures.size)
    case Rel.Sort(input, _, None) => width(input)
    case Rel.Sort(_, _, Some(_)) => None
    case Rel.Limit(input, _, _) => width(input)
    case Rel.Union(left, _) => width(left)
    case Rel.Distinct(input) => width(input)
    case Rel.Intersect(left, _, _) => width(left)
    case Rel.Except(left, _, _) => width(left)
    case Rel.Window(input, _, _, calls, _) => width(input).map(_ + calls.size)
    case Rel.Unnest(_, _, keep, _) => Some(keep.size + 1)
