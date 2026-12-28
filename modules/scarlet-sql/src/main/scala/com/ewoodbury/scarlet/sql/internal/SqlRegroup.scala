package com.ewoodbury.scarlet.sql.internal

import net.sf.jsqlparser.expression.*
import net.sf.jsqlparser.expression.operators.conditional.{AndExpression, OrExpression}
import net.sf.jsqlparser.expression.operators.relational.InExpression

/**
 * Puts back the precedence that the parser loses after `IN`.
 *
 * The parser reads everything after `x IN` as its list: `NOT x IN (1) AND b OR c` arrives as
 * `NOT (x IN ((1) AND b OR c))`. The tokens are still in the order of the text, so the tree is
 * flattened to its tests and rebuilt, `NOT` before `AND` before `OR`. A parenthesized condition
 * is one test here and is put in order when it is unwrapped itself. Parsed nodes are shared, so
 * this builds new ones.
 */
@SuppressWarnings(Array("org.wartremover.warts.Recursion"))
private[sql] object SqlRegroup:

  /** A test, and whether `OR` comes before it. */
  private final case class Test(or: Boolean, expr: Expression)

  def apply(expr: Expression): Expression =
    if !swallows(expr) then expr
    else
      val groups = tests(expr, or = true).foldLeft(Vector.empty[Vector[Expression]]) {
        case (done :+ group, Test(false, next)) => done :+ (group :+ next)
        case (done, Test(_, next)) => done :+ Vector(next)
      }
      groups
        .flatMap(_.reduceLeftOption(new AndExpression(_, _)))
        .reduceLeftOption(new OrExpression(_, _))
        .getOrElse(expr)

  /** An `IN` that holds more than its list is the last test, because it takes all that follows. */
  private def swallows(expr: Expression): Boolean = expr match
    case and: AndExpression => swallows(and.getRightExpression)
    case or: OrExpression => swallows(or.getRightExpression)
    case not: NotExpression => swallows(not.getExpression)
    case in: InExpression =>
      in.getRightExpression match
        case _: AndExpression | _: OrExpression => true
        case _ => false
    case _ => false

  private def tests(expr: Expression, or: Boolean): Vector[Test] = expr match
    case and: AndExpression =>
      tests(and.getLeftExpression, or) ++ tests(and.getRightExpression, or = false)
    case either: OrExpression =>
      tests(either.getLeftExpression, or) ++ tests(either.getRightExpression, or = true)
    case not: NotExpression =>
      first(tests(not.getExpression, or))(new NotExpression(_, not.isExclamationMark))
    case in: InExpression => first(tests(in.getRightExpression, or))(copied(in, _))
    case other => Vector(Test(or, other))

  private def first(found: Vector[Test])(change: Expression => Expression): Vector[Test] =
    found match
      case head +: rest => head.copy(expr = change(head.expr)) +: rest
      case none => none

  private def copied(in: InExpression, right: Expression): InExpression =
    val kept = new InExpression(in.getLeftExpression, right)
    kept.setNot(in.isNot)
    kept.setGlobal(in.isGlobal)
    kept.setOldOracleJoinSyntax(in.getOldOracleJoinSyntax)
    kept
