package com.ewoodbury.scarlet.sql

import scala.jdk.CollectionConverters.*

import net.sf.jsqlparser.expression.{CaseExpression, Expression, NullValue, StringValue}

import com.ewoodbury.scarlet.core.*

/**
 * A searched case: one WHEN, a THEN, and an ELSE.
 *
 * The arms are one kind. A null condition yields null. A null arm yields null when that arm is
 * chosen. An int arm beside a decimal arm takes that scale. An int arm is not widened to long.
 */
private[sql] object SqlCase:

  private[sql] def bind(
      searched: CaseExpression,
      frame: SqlConvert.Frame,
  ): (SqlConvert.Frame, Int) =
    if searched.getSwitchExpression != null then SqlConvert.unsupported(searched)
    val clauses = searched.getWhenClauses
    if clauses == null || clauses.size != 1 then SqlConvert.unsupported(searched)
    val otherwise = searched.getElseExpression
    if otherwise == null then SqlConvert.unsupported(searched)
    val clause = clauses.asScala.toList match
      case List(item) if item != null => item
      case _ => SqlConvert.unsupported(searched)
    val whenExpr = clause.getWhenExpression
    val thenExpr = clause.getThenExpression
    if whenExpr == null || thenExpr == null then SqlConvert.unsupported(clause)
    val (conditioned, condition) = SqlPred.condition(whenExpr, frame)
    if SqlConvert.kindAt(conditioned, condition) != ColumnKind.Bool then
      SqlConvert.unsupported(searched)
    val (thenFrame, thenArm) = arm(thenExpr, conditioned)
    val (elseFrame, elseArm) = arm(otherwise, thenFrame)
    val (aligned, thenAt, elseAt) = align(elseFrame, thenArm, elseArm)
    if !sameKind(aligned, thenAt, aligned, elseAt) then SqlConvert.unsupported(searched)
    aligned.bind(ColumnExpr.Case(condition, thenAt, elseAt))

  private def arm(expr: Expression, frame: SqlConvert.Frame): (SqlConvert.Frame, Option[Int]) =
    SqlConvert.unwrap(expr) match
      case _: NullValue => (frame, None)
      case value: StringValue => stringArm(value, frame)
      case other =>
        val (next, ordinal) = SqlExpr.side(other, frame)
        (next, Some(ordinal))

  private def stringArm(
      value: StringValue,
      frame: SqlConvert.Frame,
  ): (SqlConvert.Frame, Option[Int]) =
    val text = value.getValue
    if text == null then SqlConvert.unsupported(value)
    val literal =
      if text.length == 10 || DateRule.parseEpoch(text).isDefined then
        SqlDate.constant(value).getOrElse(SqlConvert.unsupported(value))
      else ColumnLiteral.Utf8(text)
    val (next, ordinal) = frame.bind(ColumnExpr.Lit(literal))
    (next, Some(ordinal))

  /** An int beside a decimal becomes that decimal. Int beside int stays int. */
  private[sql] def align(
      frame: SqlConvert.Frame,
      thenArm: Option[Int],
      elseArm: Option[Int],
  ): (SqlConvert.Frame, Option[Int], Option[Int]) =
    (thenArm, elseArm) match
      case (Some(left), Some(right)) =>
        (SqlConvert.kindAt(frame, left), SqlConvert.kindAt(frame, right)) match
          case (ColumnKind.Int32, decimal: ColumnKind.Decimal) =>
            val (next, cast) = frame.bind(ColumnExpr.Cast(left, decimal))
            (next, Some(cast), Some(right))
          case (decimal: ColumnKind.Decimal, ColumnKind.Int32) =>
            val (next, cast) = frame.bind(ColumnExpr.Cast(right, decimal))
            (next, Some(left), Some(cast))
          case _ => (frame, thenArm, elseArm)
      case _ => (frame, thenArm, elseArm)

  private[sql] def sameKind(
      thenFrame: SqlConvert.Frame,
      thenArm: Option[Int],
      elseFrame: SqlConvert.Frame,
      elseArm: Option[Int],
  ): Boolean =
    (thenArm, elseArm) match
      case (Some(left), Some(right)) =>
        SqlConvert.kindAt(thenFrame, left) == SqlConvert.kindAt(elseFrame, right)
      case (Some(_), None) | (None, Some(_)) => true
      case (None, None) => false
