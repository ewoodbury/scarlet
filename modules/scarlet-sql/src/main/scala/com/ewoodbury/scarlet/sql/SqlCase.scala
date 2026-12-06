package com.ewoodbury.scarlet.sql

import scala.jdk.CollectionConverters.*

import net.sf.jsqlparser.expression.{CaseExpression, Expression, NullValue, StringValue}

import com.ewoodbury.scarlet.core.*

/**
 * A searched case: one or more WHEN arms, each with a THEN, and an ELSE.
 *
 * The arms are one kind. One WHEN keeps a null condition as null. Later WHENs treat a null
 * condition as false and try the next arm. A null arm yields null when that arm is chosen. An int
 * arm beside a decimal arm takes that scale. An int arm is not widened to long.
 */
private[sql] object SqlCase:

  private[sql] def bind(
      searched: CaseExpression,
      frame: SqlConvert.Frame,
  ): (SqlConvert.Frame, Int) =
    if searched.getSwitchExpression != null then SqlConvert.unsupported(searched)
    val clauses = searched.getWhenClauses
    if clauses == null || clauses.isEmpty then SqlConvert.unsupported(searched)
    val otherwise = searched.getElseExpression
    if otherwise == null then SqlConvert.unsupported(searched)
    val parsed = clauses.asScala.toVector.map { clause =>
      if clause == null then SqlConvert.unsupported(searched)
      val whenExpr = clause.getWhenExpression
      val thenExpr = clause.getThenExpression
      if whenExpr == null || thenExpr == null then SqlConvert.unsupported(clause)
      (whenExpr, thenExpr)
    }
    val (conditioned, arms) =
      parsed.foldLeft((frame, Vector.empty[(Int, Option[Int])])) {
        case ((current, acc), (whenExpr, thenExpr)) =>
          val (withCond, condition) = SqlPred.condition(whenExpr, current)
          if SqlConvert.kindAt(withCond, condition) != ColumnKind.Bool then
            SqlConvert.unsupported(searched)
          val (withThen, thenArm) = arm(thenExpr, withCond)
          (withThen, acc :+ ((condition, thenArm)))
      }
    val (withElse, elseArm) = arm(otherwise, conditioned)
    val (aligned, alignedArms, elseAt) = alignAll(searched, withElse, arms, elseArm)
    if alignedArms.sizeIs == 1 then
      alignedArms.headOption match
        case Some((condition, thenAt)) => aligned.bind(ColumnExpr.Case(condition, thenAt, elseAt))
        case None => SqlConvert.unsupported(searched)
    else nest(aligned, alignedArms, elseAt)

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

  /**
   * A null condition is false, so the next arm runs. The outermost arm stays the first WHEN.
   */
  private def nest(
      frame: SqlConvert.Frame,
      arms: Vector[(Int, Option[Int])],
      elseArm: Option[Int],
  ): (SqlConvert.Frame, Int) =
    val (done, result) = arms.foldRight((frame, elseArm)) {
      case ((condition, thenArm), (current, elseAt)) =>
        val (falsified, flag) = current.bind(ColumnExpr.IsTrue(condition))
        val (next, ordinal) = falsified.bind(ColumnExpr.Case(flag, thenArm, elseAt))
        (next, Some(ordinal))
    }
    result match
      case Some(ordinal) => (done, ordinal)
      case None => SqlConvert.unsupported(new NullValue())

  /** Every present arm shares one kind. An int beside one decimal takes that scale. */
  private def alignAll(
      searched: CaseExpression,
      frame: SqlConvert.Frame,
      arms: Vector[(Int, Option[Int])],
      elseArm: Option[Int],
  ): (SqlConvert.Frame, Vector[(Int, Option[Int])], Option[Int]) =
    val present = arms.flatMap((_, arm) => arm) ++ elseArm
    val decimal = present.map(ordinal => SqlConvert.kindAt(frame, ordinal)).collectFirst {
      case kind: ColumnKind.Decimal => kind
    }
    val (aligned, castOf) = decimal match
      case None => (frame, Map.empty[Int, Int])
      case Some(kind) =>
        present.foldLeft((frame, Map.empty[Int, Int])) { case ((current, casts), ordinal) =>
          if SqlConvert.kindAt(current, ordinal) == ColumnKind.Int32 then
            val (next, cast) = current.bind(ColumnExpr.Cast(ordinal, kind))
            (next, casts.updated(ordinal, cast))
          else (current, casts)
        }
    val remapped = arms.map { (condition, arm) =>
      (condition, arm.map(ordinal => castOf.getOrElse(ordinal, ordinal)))
    }
    val elseAt = elseArm.map(ordinal => castOf.getOrElse(ordinal, ordinal))
    val kindsAgree = (remapped.map((_, arm) => arm) :+ elseAt).sliding(2).forall {
      case Seq(left, right) => sameKind(aligned, left, aligned, right)
      case _ => true
    }
    if !kindsAgree then SqlConvert.unsupported(searched)
    (aligned, remapped, elseAt)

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
