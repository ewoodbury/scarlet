package com.ewoodbury.scarlet.sql.internal

import scala.jdk.CollectionConverters.*

import net.sf.jsqlparser.expression.*
import net.sf.jsqlparser.expression.operators.relational.EqualsTo

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{ColumnExpr, ColumnLiteral, DateRule, DecimalRules}

/**
 * A searched or simple case: one or more WHEN arms, each with a THEN, and an ELSE.
 *
 * A simple case compares the switch to each WHEN value. A null switch matches no arm, so ELSE
 * runs. The arms are one kind. A null condition is not true, so that arm is skipped and a later
 * arm or the ELSE runs. A null arm yields null when that arm is chosen. An int arm beside a
 * decimal arm takes that scale, at a precision that holds every int32. An int beside a long
 * becomes a long, and a long beside a decimal becomes a decimal at the maximum precision. Any of
 * them beside a double becomes a double. A missing ELSE yields NULL when no arm matches.
 */
private[sql] object SqlCase:

  private[sql] def bind(
      searched: CaseExpression,
      frame: SqlConvert.Frame,
  ): (SqlConvert.Frame, Int) =
    val switch = searched.getSwitchExpression
    val clauses = searched.getWhenClauses
    if clauses == null || clauses.isEmpty then SqlConvert.unsupported(searched)
    val parsed = clauses.asScala.toVector.map { clause =>
      if clause == null then SqlConvert.unsupported(searched)
      val whenExpr = clause.getWhenExpression
      val thenExpr = clause.getThenExpression
      if whenExpr == null || thenExpr == null then SqlConvert.unsupported(clause)
      (whenExpr, thenExpr)
    }
    val outer = frame.userMask
    val (conditioned, arms, guard) =
      if switch == null then searchedArms(searched, parsed, frame, outer)
      else simpleArms(switch, parsed, frame, outer)
    val (withElse, elseArm) = Option(searched.getElseExpression).fold((conditioned, None)) {
      otherwise =>
        val (withArm, armAt) = armWithMask(otherwise, conditioned, guard, outer)
        (withArm, armAt)
    }
    val (aligned, alignedArms, elseAt) = alignAll(searched, withElse, arms, elseArm)
    nest(searched, aligned, alignedArms, elseAt)

  private def armWithMask(
      expr: Expression,
      frame: SqlConvert.Frame,
      mask: Option[Int],
      outer: Option[Int],
  ): (SqlConvert.Frame, Option[Int]) =
    val (next, ordinal) = arm(expr, frame.copy(userMask = mask))
    (next.copy(userMask = outer), ordinal)

  /**
   * Adds one WHEN condition and its THEN arm. The condition is evaluated only where earlier WHEN
   * conditions failed, and the arm only where the condition is true. The guard returned is the
   * bool column for "no WHEN so far matched", so a later condition or ELSE is masked too.
   */
  private def whenArm(
      frame: SqlConvert.Frame,
      guard: Option[Int],
      outer: Option[Int],
      searched: CaseExpression,
      thenExpr: Expression,
  )(build: SqlConvert.Frame => (SqlConvert.Frame, Int)): (
      SqlConvert.Frame,
      (Int, Option[Int]),
      Option[Int],
  ) =
    val (withCond, condition) = build(frame.copy(userMask = guard))
    if SqlConvert.kindAt(withCond, condition) != ColumnKind.Bool then
      SqlConvert.unsupported(searched)
    val base = withCond.copy(userMask = outer)
    val (withFlag, flag) = base.bind(ColumnExpr.IsTrue(condition))
    val (withMask, armMask) = guard match
      case None => (withFlag, flag)
      case Some(previous) => withFlag.bind(ColumnExpr.And(previous, flag))
    val (withArm, thenArm) = armWithMask(thenExpr, withMask, Some(armMask), outer)
    val (withNot, notFlag) = withArm.bind(ColumnExpr.Not(flag))
    val nextGuard = guard match
      case None => (withNot, Some(notFlag))
      case Some(previous) =>
        val (withNext, next) = withNot.bind(ColumnExpr.And(previous, notFlag))
        (withNext, Some(next))
    (nextGuard._1, (condition, thenArm), nextGuard._2)

  private def searchedArms(
      searched: CaseExpression,
      parsed: Vector[(Expression, Expression)],
      frame: SqlConvert.Frame,
      outer: Option[Int],
  ): (SqlConvert.Frame, Vector[(Int, Option[Int])], Option[Int]) =
    parsed.foldLeft(
      (frame, Vector.empty[(Int, Option[Int])], outer),
    ) { case ((current, acc, guard), (whenExpr, thenExpr)) =>
      val (next, armEntry, nextGuard) = whenArm(current, guard, outer, searched, thenExpr) {
        masked => SqlPred.condition(whenExpr, masked)
      }
      (next, acc :+ armEntry, nextGuard)
    }

  /** `CASE switch WHEN value` is `CASE WHEN switch = value`. A null WHEN value never matches. */
  private def simpleArms(
      switch: Expression,
      parsed: Vector[(Expression, Expression)],
      frame: SqlConvert.Frame,
      outer: Option[Int],
  ): (SqlConvert.Frame, Vector[(Int, Option[Int])], Option[Int]) =
    parsed.foldLeft(
      (frame, Vector.empty[(Int, Option[Int])], outer),
    ) { case ((current, acc, guard), (whenExpr, thenExpr)) =>
      val (next, armEntry, nextGuard) =
        whenArm(current, guard, outer, new CaseExpression(), thenExpr) { masked =>
          SqlConvert.unwrap(whenExpr) match
            case _: NullValue =>
              masked.bind(ColumnExpr.Lit(ColumnLiteral.Bool(false)))
            case value: BooleanValue =>
              // `SqlExpr.side` has no boolean literal and `Compare` refuses bool pairs, so a
              // `true` WHEN is the switch itself and a `false` WHEN is its negation.
              val (withSwitch, switchOrdinal) = SqlExpr.side(switch, masked)
              if value.getValue then (withSwitch, switchOrdinal)
              else withSwitch.bind(ColumnExpr.Not(switchOrdinal))
            case _ =>
              val equal = new EqualsTo()
              equal.setLeftExpression(switch)
              equal.setRightExpression(whenExpr)
              SqlPred.condition(equal, masked)
        }
      (next, acc :+ armEntry, nextGuard)
    }

  private def arm(expr: Expression, frame: SqlConvert.Frame): (SqlConvert.Frame, Option[Int]) =
    SqlConvert.unwrap(expr) match
      case _: NullValue => (frame, None)
      case param: JdbcParameter if SqlParams.isNull(param) => (frame, None)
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
      if text.length == 10 || DateRule.parseEpoch(text).isDefined ||
        DateRule.parseTime(text).isDefined
      then SqlDate.constant(value).getOrElse(SqlConvert.unsupported(value))
      else ColumnLiteral.Utf8(text)
    val (next, ordinal) = frame.bind(ColumnExpr.Lit(literal))
    (next, Some(ordinal))

  /** A string literal as text, or as a date or time when the token is one. */
  private[sql] def bindText(
      value: StringValue,
      frame: SqlConvert.Frame,
  ): (SqlConvert.Frame, Int) =
    stringArm(value, frame) match
      case (next, Some(ordinal)) => (next, ordinal)
      case _ => SqlConvert.unsupported(value)

  /**
   * A null condition is false, so the next arm runs. The outermost arm stays the first WHEN.
   */
  private def nest(
      searched: CaseExpression,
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
      case None => SqlConvert.unsupported(searched)

  /**
   * Every present arm shares one kind. An int beside one decimal takes a precision that holds it.
   */
  private def alignAll(
      searched: CaseExpression,
      frame: SqlConvert.Frame,
      arms: Vector[(Int, Option[Int])],
      elseArm: Option[Int],
  ): (SqlConvert.Frame, Vector[(Int, Option[Int])], Option[Int]) =
    val present = arms.flatMap((_, arm) => arm) ++ elseArm
    val (aligned, castOf) = oneKind(frame, present)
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

  /**
   * An int beside a decimal becomes a decimal wide enough for every int32. Int beside int stays.
   */
  private[sql] def align(
      frame: SqlConvert.Frame,
      thenArm: Option[Int],
      elseArm: Option[Int],
  ): (SqlConvert.Frame, Option[Int], Option[Int]) =
    val (aligned, castOf) = oneKind(frame, Vector(thenArm, elseArm).flatten)
    (
      aligned,
      thenArm.map(ordinal => castOf.getOrElse(ordinal, ordinal)),
      elseArm.map(ordinal => castOf.getOrElse(ordinal, ordinal)),
    )

  /** The casts that bring number arms to one kind. A double arm makes every one a double. */
  private def oneKind(
      frame: SqlConvert.Frame,
      present: Vector[Int],
  ): (SqlConvert.Frame, Map[Int, Int]) =
    val kinds = present.map(ordinal => SqlConvert.kindAt(frame, ordinal))
    val decimal = kinds.collectFirst { case kind: ColumnKind.Decimal => kind }
    if kinds.contains(ColumnKind.Float64) then castToDouble(frame, present)
    else
      decimal match
        case None if mixedWidths(present, frame) => castIntToLong(frame, present)
        case None => (frame, Map.empty[Int, Int])
        case Some(kind) => castIntToDecimal(frame, present, kind)

  private def castToDouble(
      frame: SqlConvert.Frame,
      ordinals: Seq[Int],
  ): (SqlConvert.Frame, Map[Int, Int]) =
    ordinals.foldLeft((frame, Map.empty[Int, Int])) { case ((current, casts), ordinal) =>
      SqlConvert.kindAt(current, ordinal) match
        case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Decimal(_, _) =>
          val (next, cast) = current.bind(ColumnExpr.Cast(ordinal, ColumnKind.Float64))
          (next, casts.updated(ordinal, cast))
        case _ => (current, casts)
    }

  /** Both widths present among the ordinals. */
  private def mixedWidths(ordinals: Seq[Int], frame: SqlConvert.Frame): Boolean =
    val kinds = ordinals.map(ordinal => SqlConvert.kindAt(frame, ordinal)).toSet
    kinds.contains(ColumnKind.Int32) && kinds.contains(ColumnKind.Int64)

  /** Cast every Int32 ordinal to Int64. */
  private def castIntToLong(
      frame: SqlConvert.Frame,
      ordinals: Seq[Int],
  ): (SqlConvert.Frame, Map[Int, Int]) =
    ordinals.foldLeft((frame, Map.empty[Int, Int])) { case ((current, casts), ordinal) =>
      if SqlConvert.kindAt(current, ordinal) == ColumnKind.Int32 then
        val (next, cast) = current.bind(ColumnExpr.Cast(ordinal, ColumnKind.Int64))
        (next, casts.updated(ordinal, cast))
      else (current, casts)
    }

  /**
   * Cast every Int32 or Int64 ordinal onto a decimal that can hold it at `decimal`'s scale. A
   * decimal arm of that same kind is widened to the same precision when an int is present. No int
   * leaves every arm as it was.
   */
  private def castIntToDecimal(
      frame: SqlConvert.Frame,
      ordinals: Seq[Int],
      decimal: ColumnKind.Decimal,
  ): (SqlConvert.Frame, Map[Int, Int]) =
    SqlDecimal.common(ordinals.map(SqlConvert.kindAt(frame, _))) match
      case Some(target) => SqlDecimal.cast(frame, ordinals, target)
      case None => castIntToShort(frame, ordinals, decimal)

  private def castIntToShort(
      frame: SqlConvert.Frame,
      ordinals: Seq[Int],
      decimal: ColumnKind.Decimal,
  ): (SqlConvert.Frame, Map[Int, Int]) =
    val hasInt32 =
      ordinals.exists(ordinal => SqlConvert.kindAt(frame, ordinal) == ColumnKind.Int32)
    val hasInt64 =
      ordinals.exists(ordinal => SqlConvert.kindAt(frame, ordinal) == ColumnKind.Int64)
    val target =
      if hasInt64 then holdInt64(decimal)
      else if hasInt32 then holdInt(decimal)
      else decimal
    val gap = if hasInt32 || hasInt64 then target.precision - decimal.precision else 0
    ordinals.foldLeft((frame, Map.empty[Int, Int])) { case ((current, casts), ordinal) =>
      SqlConvert.kindAt(current, ordinal) match
        case ColumnKind.Int32 | ColumnKind.Int64 if hasInt32 || hasInt64 =>
          val (next, cast) = current.bind(ColumnExpr.Cast(ordinal, target))
          (next, casts.updated(ordinal, cast))
        case ColumnKind.Decimal(precision, scale)
            if gap > 0 && precision == decimal.precision && scale == decimal.scale =>
          val (next, widened) = widen(current, ordinal, gap)
          (next, casts.updated(ordinal, widened))
        case _ => (current, casts)
    }

  /** Precision that holds every int32 at this scale, and at least the decimal arm's precision. */
  private def holdInt(decimal: ColumnKind.Decimal): ColumnKind.Decimal =
    val digits =
      math.min(DecimalRules.MaxPrecision, DecimalRules.Int32Precision + decimal.scale)
    if digits <= decimal.precision then decimal
    else ColumnKind.Decimal(digits, decimal.scale)

  /** The maximum precision at this scale, holding every int64 as far as that cap allows. */
  private def holdInt64(decimal: ColumnKind.Decimal): ColumnKind.Decimal =
    if decimal.precision >= DecimalRules.MaxPrecision then decimal
    else ColumnKind.Decimal(DecimalRules.MaxPrecision, decimal.scale)

  /**
   * `Cast` turns an int into a decimal and does not rescale a decimal column. One multiply by 1
   * raises that column's precision by `gap` and keeps the unscaled value and the scale.
   */
  private def widen(
      frame: SqlConvert.Frame,
      ordinal: Int,
      gap: Int,
  ): (SqlConvert.Frame, Int) =
    val (withOne, one) = frame.bind(ColumnExpr.Lit(ColumnLiteral.Decimal(gap, 0, 1L)))
    withOne.bind(ColumnExpr.Mul(ordinal, one))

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
