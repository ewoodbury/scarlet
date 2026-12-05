package com.ewoodbury.scarlet.sql

import net.sf.jsqlparser.expression.*
import net.sf.jsqlparser.expression.operators.arithmetic.{
  Addition,
  Division,
  Multiplication,
  Subtraction,
}
import net.sf.jsqlparser.expression.operators.relational.Between
import net.sf.jsqlparser.schema.Column

import com.ewoodbury.scarlet.core.*

/**
 * `left BETWEEN low AND high`, both ends inclusive.
 *
 * `NOT BETWEEN` is `left < low OR left > high`. When `left` is a column and both bounds are
 * literals of one kind the compare already accepts, the column stays on the left and each bound is
 * a literal filter. Arithmetic of number literals is computed and then compared, so `0.06 - 0.01`
 * is a decimal bound. Otherwise all three sides are placed and compared. A subquery bound or two
 * different kinds names this node. A null on any side matches neither side.
 */
private[sql] object SqlBetween:

  /** A filter. Inclusive bounds are two compares. The outside pair is one disjunction. */
  private[sql] def predicate(
      between: Between,
      frame: SqlConvert.Frame,
      outerNot: Boolean,
  ): SqlConvert.Frame =
    ends(between, frame) match
      case Ends.Literals(found) =>
        if negated(between, outerNot) then
          val (built, ordinal) = outside(found, frame)
          built.filter(ordinal, ColumnCompare(CompareOp.Eq, ColumnLiteral.Bool(true)))
        else
          frame
            .filter(found.ordinal, ColumnCompare(CompareOp.Ge, found.low))
            .filter(found.ordinal, ColumnCompare(CompareOp.Le, found.high))
      case Ends.Computed(ordinal, low, high) =>
        val (built, flag) =
          if negated(between, outerNot) then
            span(CompareOp.Lt, CompareOp.Gt, ordinal, low, high, frame, or = true)
          else span(CompareOp.Ge, CompareOp.Le, ordinal, low, high, frame, or = false)
        built.filter(flag, ColumnCompare(CompareOp.Eq, ColumnLiteral.Bool(true)))
      case Ends.Placed(left, low, high) =>
        val (placed, ordinal) = SqlExpr.side(left, frame)
        val (built, flag) =
          if negated(between, outerNot) then
            span(CompareOp.Lt, CompareOp.Gt, ordinal, low, high, placed, or = true)
          else span(CompareOp.Ge, CompareOp.Le, ordinal, low, high, placed, or = false)
        built.filter(flag, ColumnCompare(CompareOp.Eq, ColumnLiteral.Bool(true)))

  /** A boolean column, for AND, OR, NOT, and a searched case. */
  private[sql] def asBool(
      between: Between,
      frame: SqlConvert.Frame,
      outerNot: Boolean,
  ): (SqlConvert.Frame, Int) =
    ends(between, frame) match
      case Ends.Literals(found) =>
        if negated(between, outerNot) then outside(found, frame) else inside(found, frame)
      case Ends.Computed(ordinal, low, high) =>
        if negated(between, outerNot) then
          span(CompareOp.Lt, CompareOp.Gt, ordinal, low, high, frame, or = true)
        else span(CompareOp.Ge, CompareOp.Le, ordinal, low, high, frame, or = false)
      case Ends.Placed(left, low, high) =>
        val (placed, ordinal) = SqlExpr.side(left, frame)
        if negated(between, outerNot) then
          span(CompareOp.Lt, CompareOp.Gt, ordinal, low, high, placed, or = true)
        else span(CompareOp.Ge, CompareOp.Le, ordinal, low, high, placed, or = false)

  private def negated(between: Between, outerNot: Boolean): Boolean =
    between.isNot != outerNot

  private def inside(found: Bounds, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    val (lowFrame, lowFlag) = compared(CompareOp.Ge, found.ordinal, found.low, frame)
    val (highFrame, highFlag) = compared(CompareOp.Le, found.ordinal, found.high, lowFrame)
    highFrame.bind(ColumnExpr.And(lowFlag, highFlag))

  private def outside(found: Bounds, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    val (lowFrame, lowFlag) = compared(CompareOp.Lt, found.ordinal, found.low, frame)
    val (highFrame, highFlag) = compared(CompareOp.Gt, found.ordinal, found.high, lowFrame)
    highFrame.bind(ColumnExpr.Or(lowFlag, highFlag))

  private def span(
      lowOp: CompareOp,
      highOp: CompareOp,
      ordinal: Int,
      low: Expression,
      high: Expression,
      frame: SqlConvert.Frame,
      or: Boolean,
  ): (SqlConvert.Frame, Int) =
    val (lowFrame, lowAt) = SqlExpr.side(low, frame)
    val (highFrame, highAt) = SqlExpr.side(high, lowFrame)
    val (lowCompared, lowFlag) = highFrame.bind(ColumnExpr.Compare(lowOp, ordinal, lowAt))
    val (highCompared, highFlag) = lowCompared.bind(ColumnExpr.Compare(highOp, ordinal, highAt))
    val join = if or then ColumnExpr.Or(lowFlag, highFlag) else ColumnExpr.And(lowFlag, highFlag)
    highCompared.bind(join)

  private def compared(
      op: CompareOp,
      ordinal: Int,
      literal: ColumnLiteral,
      frame: SqlConvert.Frame,
  ): (SqlConvert.Frame, Int) =
    val (withValue, value) = frame.bind(ColumnExpr.Lit(literal))
    withValue.bind(ColumnExpr.Compare(op, ordinal, value))

  private def ends(between: Between, frame: SqlConvert.Frame): Ends =
    val left = between.getLeftExpression
    if left == null then SqlConvert.unsupported(between)
    val lowExpr = between.getBetweenExpressionStart
    val highExpr = between.getBetweenExpressionEnd
    if lowExpr == null || highExpr == null then SqlConvert.unsupported(between)
    SqlConvert.plainColumn(left, frame) match
      case Some(ordinal) =>
        val column = SqlConvert.kindAt(frame, ordinal)
        (kindOf(lowExpr, column), kindOf(highExpr, column)) match
          case (Some(lowKind), Some(highKind)) =>
            if lowKind != highKind || !accepted(lowKind, column) then
              SqlConvert.unsupported(between)
            Ends.Literals(
              Bounds(
                ordinal,
                valueOf(lowExpr, column, between),
                valueOf(highExpr, column, between),
              ),
            )
          case _ if arithmetic(lowExpr) && arithmetic(highExpr) =>
            Ends.Computed(ordinal, lowExpr, highExpr)
          case _ if columnBound(lowExpr) || columnBound(highExpr) =>
            Ends.Placed(left, lowExpr, highExpr)
          case _ => SqlConvert.unsupported(between)
      case None => Ends.Placed(left, lowExpr, highExpr)

  /** A bound that mentions a column, including arithmetic of that column. */
  private def columnBound(expr: Expression): Boolean =
    SqlConvert.unwrap(expr) match
      case _: Column => true
      case signed: SignedExpression =>
        val inner = signed.getExpression
        inner != null && columnBound(inner)
      case add: Addition =>
        columnBound(add.getLeftExpression) || columnBound(add.getRightExpression)
      case sub: Subtraction =>
        columnBound(sub.getLeftExpression) || columnBound(sub.getRightExpression)
      case mul: Multiplication =>
        columnBound(mul.getLeftExpression) || columnBound(mul.getRightExpression)
      case div: Division =>
        columnBound(div.getLeftExpression) || columnBound(div.getRightExpression)
      case _ => false

  /** Number literals and arithmetic of those literals. A column or a subquery is not one. */
  private def arithmetic(expr: Expression): Boolean =
    SqlConvert.unwrap(expr) match
      case _: LongValue | _: DoubleValue => true
      case signed: SignedExpression =>
        val inner = signed.getExpression
        inner != null && arithmetic(inner)
      case add: Addition =>
        arithmetic(add.getLeftExpression) && arithmetic(add.getRightExpression)
      case sub: Subtraction =>
        arithmetic(sub.getLeftExpression) && arithmetic(sub.getRightExpression)
      case mul: Multiplication =>
        arithmetic(mul.getLeftExpression) && arithmetic(mul.getRightExpression)
      case div: Division =>
        arithmetic(div.getLeftExpression) && arithmetic(div.getRightExpression)
      case _ => false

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

  private enum Ends:
    case Literals(bounds: Bounds)
    case Computed(column: Int, low: Expression, high: Expression)
    case Placed(left: Expression, low: Expression, high: Expression)

  private final case class Bounds(ordinal: Int, low: ColumnLiteral, high: ColumnLiteral)

  private enum Kind:
    case Number, Text, Date
