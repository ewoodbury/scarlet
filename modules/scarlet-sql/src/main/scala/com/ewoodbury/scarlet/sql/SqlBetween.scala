package com.ewoodbury.scarlet.sql

import net.sf.jsqlparser.expression.*
import net.sf.jsqlparser.expression.operators.relational.Between

import com.ewoodbury.scarlet.core.*

/**
 * `column BETWEEN low AND high`, both ends inclusive.
 *
 * `NOT BETWEEN` is `column < low OR column > high`. The column stays on the left. Both bounds are
 * one kind the compare already accepts: an int, a long, a string, or a date. A column on the
 * right, a subquery bound, or two different kinds names this node. A null column matches neither
 * side.
 */
private[sql] object SqlBetween:

  /** A filter. Inclusive bounds are two compares. The outside pair is one disjunction. */
  private[sql] def predicate(
      between: Between,
      frame: SqlConvert.Frame,
      outerNot: Boolean,
  ): SqlConvert.Frame =
    if negated(between, outerNot) then
      val (built, ordinal) = outside(between, frame)
      built.filter(ordinal, ColumnCompare(CompareOp.Eq, ColumnLiteral.Bool(true)))
    else
      val found = bounds(between, frame)
      frame
        .filter(found.ordinal, ColumnCompare(CompareOp.Ge, found.low))
        .filter(found.ordinal, ColumnCompare(CompareOp.Le, found.high))

  /** A boolean column, for AND, OR, NOT, and a searched case. */
  private[sql] def asBool(
      between: Between,
      frame: SqlConvert.Frame,
      outerNot: Boolean,
  ): (SqlConvert.Frame, Int) =
    if negated(between, outerNot) then outside(between, frame) else inside(between, frame)

  private def negated(between: Between, outerNot: Boolean): Boolean =
    between.isNot != outerNot

  private def inside(between: Between, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    val found = bounds(between, frame)
    val (lowFrame, lowFlag) = compared(CompareOp.Ge, found.ordinal, found.low, frame)
    val (highFrame, highFlag) = compared(CompareOp.Le, found.ordinal, found.high, lowFrame)
    highFrame.bind(ColumnExpr.And(lowFlag, highFlag))

  private def outside(between: Between, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    val found = bounds(between, frame)
    val (lowFrame, lowFlag) = compared(CompareOp.Lt, found.ordinal, found.low, frame)
    val (highFrame, highFlag) = compared(CompareOp.Gt, found.ordinal, found.high, lowFrame)
    highFrame.bind(ColumnExpr.Or(lowFlag, highFlag))

  private def compared(
      op: CompareOp,
      ordinal: Int,
      literal: ColumnLiteral,
      frame: SqlConvert.Frame,
  ): (SqlConvert.Frame, Int) =
    val (withValue, value) = frame.bind(ColumnExpr.Lit(literal))
    withValue.bind(ColumnExpr.Compare(op, ordinal, value))

  private def bounds(between: Between, frame: SqlConvert.Frame): Bounds =
    val left = between.getLeftExpression
    if left == null then SqlConvert.unsupported(between)
    val ordinal =
      SqlConvert.plainColumn(left, frame).getOrElse(SqlConvert.unsupported(between))
    val column = SqlConvert.kindAt(frame, ordinal)
    val lowExpr = between.getBetweenExpressionStart
    val highExpr = between.getBetweenExpressionEnd
    if lowExpr == null || highExpr == null then SqlConvert.unsupported(between)
    val lowKind = kindOf(lowExpr, column).getOrElse(SqlConvert.unsupported(between))
    val highKind = kindOf(highExpr, column).getOrElse(SqlConvert.unsupported(between))
    if lowKind != highKind || !accepted(lowKind, column) then SqlConvert.unsupported(between)
    Bounds(ordinal, valueOf(lowExpr, column, between), valueOf(highExpr, column, between))

  private def valueOf(
      expr: Expression,
      column: ColumnKind,
      between: Between,
  ): ColumnLiteral =
    SqlExpr.typedLiteral(SqlConvert.unwrap(expr), column) match
      case Some(literal) if ColumnCompare(CompareOp.Ge, literal).allows(column) => literal
      case _ => SqlConvert.unsupported(between)

  /** Int and long are one numeric kind. A date-shaped string on text stays text. */
  private def kindOf(expr: Expression, column: ColumnKind): Option[Kind] =
    SqlConvert.unwrap(expr) match
      case _: LongValue => Some(Kind.Number)
      case signed: SignedExpression if signed.getSign == '-' =>
        val inner = signed.getExpression
        if inner == null then None
        else
          inner match
            case _: LongValue => Some(Kind.Number)
            case _ => None
      case value: StringValue => stringKind(value, column)
      case cast: CastExpression if cast.isDate || cast.isTimeStamp => Some(Kind.Date)
      case other if SqlDate.binds(other) => Some(Kind.Date)
      case _ => None

  private def stringKind(value: StringValue, column: ColumnKind): Option[Kind] =
    val text = value.getValue
    if text == null then None
    else if column == ColumnKind.Utf8 then Some(Kind.Text)
    else if dateShaped(text) then Some(Kind.Date)
    else None

  private def dateShaped(text: String): Boolean =
    text.length == 10 || DateRule.parseEpoch(text).isDefined

  private def accepted(bound: Kind, column: ColumnKind): Boolean = (bound, column) match
    case (Kind.Number, ColumnKind.Int32 | ColumnKind.Int64) => true
    case (Kind.Text, ColumnKind.Utf8) => true
    case (Kind.Date, ColumnKind.Int32 | ColumnKind.Int64) => true
    case _ => false

  private final case class Bounds(ordinal: Int, low: ColumnLiteral, high: ColumnLiteral)

  private enum Kind:
    case Number, Text, Date
