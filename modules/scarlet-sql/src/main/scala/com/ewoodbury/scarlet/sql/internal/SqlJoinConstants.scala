package com.ewoodbury.scarlet.sql.internal

import net.sf.jsqlparser.expression.*
import net.sf.jsqlparser.expression.operators.conditional.{AndExpression, OrExpression}
import net.sf.jsqlparser.expression.operators.relational.*
import net.sf.jsqlparser.statement.select.Join

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{ColumnExpr, ColumnLiteral}

/** Literal boolean conditions in an ON clause, and a constant outer join. */
private[sql] object SqlJoinConstants:

  /** Three-valued constant truth: outer None is not constant, inner None is unknown/NULL. */
  private def const(expr: Expression): Option[Option[Boolean]] =
    SqlConvert.unwrap(expr) match
      case value: BooleanValue => Some(Some(value.getValue))
      case _: NullValue => Some(None)
      case not: NotExpression => const(not.getExpression).map(_.map(value => !value))
      case and: AndExpression => binary(and.getLeftExpression, and.getRightExpression)(and3)
      case or: OrExpression => binary(or.getLeftExpression, or.getRightExpression)(or3)
      case eq: EqualsTo => comparison(eq.getLeftExpression, eq.getRightExpression)(_ == _)
      case ne: NotEqualsTo => comparison(ne.getLeftExpression, ne.getRightExpression)(_ != _)
      case gt: GreaterThan => comparison(gt.getLeftExpression, gt.getRightExpression)(_ > _)
      case ge: GreaterThanEquals =>
        comparison(ge.getLeftExpression, ge.getRightExpression)(_ >= _)
      case lt: MinorThan => comparison(lt.getLeftExpression, lt.getRightExpression)(_ < _)
      case le: MinorThanEquals =>
        comparison(le.getLeftExpression, le.getRightExpression)(_ <= _)
      case _ => None

  private def binary(
      leftExpr: Expression,
      rightExpr: Expression,
  )(op: (Option[Boolean], Option[Boolean]) => Option[Boolean]): Option[Option[Boolean]] =
    for
      left <- const(leftExpr)
      right <- const(rightExpr)
    yield op(left, right)

  private def and3(left: Option[Boolean], right: Option[Boolean]): Option[Boolean] =
    (left, right) match
      case (Some(false), _) | (_, Some(false)) => Some(false)
      case (Some(true), other) => other
      case (other, Some(true)) => other
      case _ => None

  private def or3(left: Option[Boolean], right: Option[Boolean]): Option[Boolean] =
    (left, right) match
      case (Some(true), _) | (_, Some(true)) => Some(true)
      case (Some(false), other) => other
      case (other, Some(false)) => other
      case _ => None

  private def comparison(leftExpr: Expression, rightExpr: Expression)(
      op: (Long, Long) => Boolean,
  ): Option[Option[Boolean]] =
    (longValue(leftExpr), longValue(rightExpr)) match
      case (Some(left), Some(right)) => Some(Some(op(left, right)))
      case _ if isNull(leftExpr) || isNull(rightExpr) => Some(None)
      case _ => None

  private def isNull(expr: Expression): Boolean =
    SqlConvert.unwrap(expr).isInstanceOf[NullValue]

  private def longValue(expr: Expression): Option[Long] =
    SqlConvert.unwrap(expr) match
      case value: LongValue => Some(value.getValue)
      case signed: SignedExpression =>
        longValue(signed.getExpression).map { value =>
          if signed.getSign == '-' then -value else value
        }
      case _ => None

  /** A top-level ON condition: NULL is unknown and never matches. */
  def truth(expr: Expression): Option[Boolean] =
    const(expr).map(_.getOrElse(false))

  def known(expr: Expression): Boolean = const(expr).isDefined

  def isTrue(expr: Expression): Boolean = truth(expr).contains(true)

  def isFalse(expr: Expression): Boolean = truth(expr).contains(false)

  /** A crossing conjunct that is not a constant or a column expression. */
  def badCrossing(expr: Expression): Boolean =
    (!known(expr) && SqlCommaLink.columnsIn(expr).isEmpty) || SqlSubquery.nested(expr)

  /**
   * Fold constants in a top-level OR tree. MySQL-style `false OR x` and `null OR x` match the same
   * rows as `x`; `true OR x` matches every row.
   */
  def simplify(expr: Expression): Expression =
    SqlConvert.unwrap(expr) match
      case or: OrExpression =>
        val left = simplify(or.getLeftExpression)
        val right = simplify(or.getRightExpression)
        if truth(left).contains(true) then left
        else if truth(right).contains(true) then right
        else if known(left) then right
        else if known(right) then left
        else if (left eq or.getLeftExpression) && (right eq or.getRightExpression) then or
        else new OrExpression(left, right)
      case other => other

  /**
   * An outer join whose ON clause is a constant: `matches` true for ON TRUE, false for ON FALSE or
   * NULL. Synthetic keys produce every pair or no pair while keeping the outer null padding.
   */
  def join(
      chain: SqlFrom.Chain,
      join: Join,
      rightName: String,
      right: Dataset[Row],
      rightAliased: Boolean,
      rightFields: Vector[ColumnField],
      matches: Boolean,
  ): SqlFrom.Chain =
    val leftFields = SqlConvert.fieldsOf(chain.frame.rows)
    val leftWidth = leftFields.size
    val rightWidth = rightFields.size
    val rightValue = if matches then 1 else 0
    val leftKeyed = SqlRel.compute(
      chain.frame.rows,
      ColumnExpr.Lit(ColumnLiteral.Int32(1)),
      SqlCommaLink.marker,
    )
    val rightKeyed = SqlRel.compute(
      right,
      ColumnExpr.Lit(ColumnLiteral.Int32(rightValue)),
      SqlCommaLink.marker,
    )
    val layout =
      if join.isFull then
        SqlOuterJoin.full(leftKeyed, rightKeyed, Vector(leftWidth), Vector(rightWidth))
      else if join.isRight then
        SqlOuterJoin.right(leftKeyed, rightKeyed, Vector(leftWidth), Vector(rightWidth))
      else SqlOuterJoin.left(leftKeyed, rightKeyed, Vector(leftWidth), Vector(rightWidth))
    val spec =
      leftFields.zipWithIndex.map((field, ordinal) => (ordinal, field.name)) ++
        rightFields.zipWithIndex.map((field, ordinal) => (leftWidth + 1 + ordinal, field.name))
    val projected = SqlRel.project(layout, spec)
    val sides = chain.sides :+ SqlFrom.Side(
      rightName,
      Vector.range(leftWidth, leftWidth + rightWidth),
      rightAliased,
    )
    val frame = chain.frame.copy(
      rows = projected,
      names = chain.frame.names + rightName,
      scopes = sides.map(side => (side.name, side.ordinals)),
    )
    SqlFrom.Chain(frame, sides, chain.reads)
