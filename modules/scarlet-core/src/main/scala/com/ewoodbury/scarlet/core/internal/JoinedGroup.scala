package com.ewoodbury.scarlet.core.internal

import com.ewoodbury.scarlet.core.ColumnKind

/**
 * A group on the key of an inner join groups each side first.
 *
 * Each side groups by its join key, with the measures that read it. Every key then has one row a
 * side, and the join of those rows multiplies: a pair count is `countL * countR`, a sum or present
 * count of one side is that side's value times the other side's count, and a min or max is the
 * side's own. A null key drops on both paths. The products are long and wrap like the long sum
 * they replace, so the result is exact. No expression runs on a row it did not run on before,
 * because only columns are grouped. A distinct measure, a sum of a non-integer column, a float min
 * or max (which zero it returns depends on the order rows arrive), or any key other than the join
 * key keeps the plan, as does a result whose fields differ.
 */
private[core] object JoinedGroup:

  def below(group: Rel): Option[Rel] = group match
    case Rel.Aggregate(input, Vector(key), measures, None) =>
      val (join, at) = input match
        case join: Rel.Join => (Some(join), (o: Int) => Option(o))
        case Rel.Project(join: Rel.Join, spec, None) =>
          (Some(join), (o: Int) => spec.lift(o).collect { case (Expr.Col(c), _) => c })
        case _ => (None, (_: Int) => None)
      join.flatMap {
        case Rel.Join(left, right, leftKey, rightKey, broadcast, false, JoinPlace.Wide, _)
            if at(key).contains(leftKey.ordinal) =>
          for
            names <- WideFields.knownRel(group).map(_.map(_.name))
            sides <- split(left, right, rightKey, measures, at)
            grouped = joined(left, right, leftKey, rightKey, broadcast, sides, names)
            if WideFields.knownRel(grouped) == WideFields.knownRel(group)
          yield grouped
        case _ => None
      }
    case _ => None

  /** Each measure in order, as (on the left, the measure on that side's own columns). */
  private def split(
      left: Rel,
      right: Rel,
      rightKey: JoinKey,
      measures: Vector[Measure],
      at: Int => Option[Int],
  ): Option[Vector[(Boolean, Measure)]] =
    for
      lf <- WideFields.knownRel(left)
      rf <- WideFields.knownRel(right)
      sides <- measures.foldLeft(Option(Vector.empty[(Boolean, Measure)])) { (acc, measure) =>
        for
          done <- acc
          o <- at(measure.source)
          onLeft = o < lf.size
          local <-
            if onLeft then Some(o)
            else Optimize.rightOrdinal(o - lf.size, rightKey.ordinal, rf.size)
          field <- (if onLeft then lf else rf).lift(local)
          if splits(measure, field.kind)
        yield done :+ (onLeft, measure.moved(_ => local))
      }
    yield sides

  private def splits(measure: Measure, kind: ColumnKind): Boolean = measure match
    case Measure.Sum(_) => kind == ColumnKind.Int32 || kind == ColumnKind.Int64
    case Measure.Min(_) | Measure.Max(_) =>
      kind != ColumnKind.Float64 && kind != ColumnKind.Float32
    case Measure.Present(_) => true
    case Measure.Distinct(_) | Measure.StdDev(_, _) | Measure.Variance(_, _) |
        Measure.Pick(_, _, _) | Measure.StringAgg(_, _, _) | Measure.Quantile(_, _, _, _, _) =>
      false

  private def counted(measure: Measure): Boolean = measure match
    case Measure.Sum(_) | Measure.Present(_) => true
    case _ => false

  /** Join output: key, countL, left measures, countR, right measures. */
  private def joined(
      left: Rel,
      right: Rel,
      leftKey: JoinKey,
      rightKey: JoinKey,
      broadcast: Option[Boolean],
      sides: Vector[(Boolean, Measure)],
      names: Vector[String],
  ): Rel =
    val leftSide = sides.collect { case (true, measure) => measure }
    val rightSide = sides.collect { case (false, measure) => measure }
    val countR = 2 + leftSide.size
    def times(a: Int, b: Int) = Expr.Call(ColumnExpr.Mul(0, 1), Vector(Expr.Col(a), Expr.Col(b)))
    val (_, _, measured) = sides.foldLeft((0, 0, Vector.empty[Expr])) {
      case ((l, r, out), (true, measure)) =>
        (l + 1, r, out :+ (if counted(measure) then times(2 + l, countR) else Expr.Col(2 + l)))
      case ((l, r, out), (false, measure)) =>
        val at = countR + 1 + r
        (l, r + 1, out :+ (if counted(measure) then times(at, 1) else Expr.Col(at)))
    }
    Rel.Project(
      Rel.Join(
        Rel.Aggregate(left, Vector(leftKey.ordinal), leftSide),
        Rel.Aggregate(right, Vector(rightKey.ordinal), rightSide),
        JoinKey(0),
        JoinKey(0),
        broadcast,
        outer = false,
      ),
      (Vector(Expr.Col(0), times(1, countR)) ++ measured).zip(names),
    )
