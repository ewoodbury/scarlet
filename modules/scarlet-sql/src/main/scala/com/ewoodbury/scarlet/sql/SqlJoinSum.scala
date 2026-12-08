package com.ewoodbury.scarlet.sql

import net.sf.jsqlparser.expression.Expression
import net.sf.jsqlparser.expression.operators.arithmetic.Addition

import com.ewoodbury.scarlet.core.*

/**
 * A SQL `sum(a + b)` over an inner join, read from a group on the join key.
 *
 * `a` and `b` are bound on their own. The rows group by the left join key with the sum, min, max,
 * and present count of each, so `JoinedGroup` groups each side first when `a` and `b` each read
 * one side. A global group then adds the keys up. The pair sum is `sum(a) + sum(b)` only when it
 * is exact: every pair has both values (a pair with a null drops from the pair sum), and the pair
 * add cannot wrap. A long add wraps in the same ring as the long sums. An int add is exact when
 * the extremes add inside the int range. Otherwise this is None and the caller sums the pairs.
 */
private[sql] object SqlJoinSum:

  def apply(expr: Expression, frame: SqlConvert.Frame): Option[Long] =
    SqlConvert.unwrap(expr) match
      case add: Addition =>
        keyAt(frame.rows.plan).flatMap { key =>
          val (left, a) = SqlExpr.side(add.getLeftExpression, frame)
          val (both, b) = SqlExpr.side(add.getRightExpression, left)
          (SqlConvert.kindAt(both, a), SqlConvert.kindAt(both, b)) match
            case (ColumnKind.Int32, ColumnKind.Int32) => summed(both, key, a, b, narrow = true)
            case (ColumnKind.Int32 | ColumnKind.Int64, ColumnKind.Int32 | ColumnKind.Int64) =>
              summed(both, key, a, b, narrow = false)
            case _ => None
        }
      case _ => None

  /** The left join key's column, under filters and projects that keep it. */
  private def keyAt(plan: Plan[?]): Option[Int] = plan match
    case Plan.RelOp(rel, _) => keyOf(rel)
    case _ => None

  private def keyOf(rel: Rel): Option[Int] = rel match
    case Rel.Join(_, _, leftKey, _, _, false) => Some(leftKey.ordinal)
    case Rel.Filter(input, _, _) => keyOf(input)
    case Rel.Project(input, spec) =>
      keyOf(input).map(key => spec.indexWhere(_._1 == Expr.Col(key))).filter(_ >= 0)
    case _ => None

  private def summed(
      frame: SqlConvert.Frame,
      key: Int,
      a: Int,
      b: Int,
      narrow: Boolean,
  ): Option[Long] =
    def side(at: Int) =
      Vector(Measure.Sum(at), Measure.Min(at), Measure.Max(at), Measure.Present(at))
    // Per key: key, count, then sum, min, max, present of a, then of b.
    val perKey = frame.rows.groupColumns(Vector(key), side(a) ++ side(b))
    val total = Vector(Measure.Sum(1)) ++ Vector(2, 6).flatMap { at =>
      Vector(Measure.Sum(at), Measure.Min(at + 1), Measure.Max(at + 1), Measure.Sum(at + 3))
    }
    // One row: count of keys, pair count, then sum, min, max, present of a, then of b.
    perKey.groupColumns(Vector.empty, total).collect().toList match
      case List(row) =>
        row.cells.drop(1).map(long) match
          case Vector(None, _, _, _, _, _, _, _, _) => Some(0L)
          case Vector(Some(pairs), sumA, minA, maxA, Some(withA), sumB, minB, maxB, Some(withB))
              if withA == pairs && withB == pairs =>
            val fits = !narrow || (for lowA <- minA; highA <- maxA; lowB <- minB; highB <- maxB
            yield lowA + lowB >= Int.MinValue && highA + highB <= Int.MaxValue).getOrElse(true)
            if fits then Some(sumA.getOrElse(0L) + sumB.getOrElse(0L)) else None
          case _ => None
      case _ => None

  private def long(cell: Cell): Option[Long] = cell match
    case Cell.Int32(value) => Some(value.toLong)
    case Cell.Int64(value) => Some(value)
    case _ => None
