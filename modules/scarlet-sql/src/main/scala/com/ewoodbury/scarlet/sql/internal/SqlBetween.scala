package com.ewoodbury.scarlet.sql.internal

import net.sf.jsqlparser.expression.*
import net.sf.jsqlparser.expression.operators.arithmetic.{
  Addition,
  Division,
  IntegerDivision,
  Multiplication,
  Subtraction,
}
import net.sf.jsqlparser.expression.operators.relational.Between
import net.sf.jsqlparser.schema.Column
import net.sf.jsqlparser.statement.select.ParenthesedSelect

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

/**
 * `left BETWEEN low AND high`, both ends inclusive.
 *
 * `NOT BETWEEN` is `left < low OR left > high`. When `left` is a column and both bounds are
 * literals of one kind the compare already accepts, the column stays on the left and each bound is
 * a literal filter. An int bound beside a decimal column takes that scale. Arithmetic that is not
 * a pair of number literals is placed and compared, so `0.06 - 0.01` and `lo + 1` are bounds.
 * Otherwise all three sides are placed and compared, widening mixed int/long and int/long/decimal
 * sides to one kind first. An uncorrelated scalar bound runs once and is that literal, and zero
 * rows are a null bound. A correlated subquery or two different kinds names this node. A null on
 * any side matches neither side.
 */
private[sql] object SqlBetween:

  /** A filter. Inclusive bounds are two compares. The outside pair is one disjunction. */
  private[sql] def predicate(
      between: Between,
      frame: SqlConvert.Frame,
      outerNot: Boolean,
  ): SqlConvert.Frame =
    if nullSide(between) then
      val (built, flag) = nullAware(between, frame, outerNot)
      built.filter(flag, ColumnCompare(CompareOp.Eq, ColumnLiteral.Bool(true)))
    else literalPredicate(between, frame, outerNot)

  private def literalPredicate(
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
    if nullSide(between) then nullAware(between, frame, outerNot)
    else literalBool(between, frame, outerNot)

  private def literalBool(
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

  /** A null literal on the value or either bound. The compare is unknown, so it is not true. */
  private def nullSide(between: Between): Boolean =
    literalNull(between.getLeftExpression) ||
      literalNull(between.getBetweenExpressionStart) ||
      literalNull(between.getBetweenExpressionEnd)

  private def literalNull(expr: Expression): Boolean = SqlParams.isNull(expr)

  /**
   * `NULL` on the value makes the whole predicate unknown, including `NOT BETWEEN`. A null bound
   * drops only that compare: `NOT BETWEEN` can still keep the other side.
   */
  private def nullAware(
      between: Between,
      frame: SqlConvert.Frame,
      outerNot: Boolean,
  ): (SqlConvert.Frame, Int) =
    val left = between.getLeftExpression
    if left == null || literalNull(left) then SqlParams.unknownBool(frame)
    else
      val low = between.getBetweenExpressionStart
      val high = between.getBetweenExpressionEnd
      if low == null || high == null then SqlConvert.unsupported(between)
      val (placed, ordinal) = SqlConvert.plainColumn(left, frame) match
        case Some(column) => (frame, column)
        case None => SqlExpr.side(left, frame)
      val (lowFrame, lowAt) =
        if literalNull(low) then (placed, None)
        else
          val (bound, at) = placeBound(low, ordinal, placed)
          (bound, Some(at))
      val (highFrame, highAt) =
        if literalNull(high) then (lowFrame, None)
        else
          val (bound, at) = placeBound(high, ordinal, lowFrame)
          (bound, Some(at))
      val (widenedFrame, leftAt, widenedLow, widenedHigh) =
        widened(highFrame, ordinal, lowAt, highAt)
      val (lowOp, highOp, or) =
        if negated(between, outerNot) then (CompareOp.Lt, CompareOp.Gt, true)
        else (CompareOp.Ge, CompareOp.Le, false)
      val (lowFrame2, lowFlag) = widenedLow match
        case Some(at) => widenedFrame.bind(ColumnExpr.Compare(lowOp, leftAt, at))
        case None => SqlParams.unknownBool(widenedFrame)
      val (highFrame2, highFlag) = widenedHigh match
        case Some(at) => lowFrame2.bind(ColumnExpr.Compare(highOp, leftAt, at))
        case None => SqlParams.unknownBool(lowFrame2)
      val join =
        if or then ColumnExpr.Or(lowFlag, highFlag) else ColumnExpr.And(lowFlag, highFlag)
      highFrame2.bind(join)

  private def placeBound(
      expr: Expression,
      ordinal: Int,
      frame: SqlConvert.Frame,
  ): (SqlConvert.Frame, Int) =
    temporalBound(expr, ordinal, frame).getOrElse(SqlExpr.side(expr, frame))

  /** A date or timestamp literal beside a temporal or integer column takes that kind. */
  private def temporalBound(
      expr: Expression,
      ordinal: Int,
      frame: SqlConvert.Frame,
  ): Option[(SqlConvert.Frame, Int)] =
    SqlConvert.kindAt(frame, ordinal) match
      case kind @ (ColumnKind.Date | ColumnKind.Timestamp | ColumnKind.Time | ColumnKind.Int32 |
          ColumnKind.Int64) if SqlDate.binds(expr) =>
        SqlExpr
          .typedLiteral(SqlConvert.unwrap(expr), kind)
          .map(literal => frame.bind(ColumnExpr.Lit(literal)))
      case _ => None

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
    val (widenedFrame, leftAt, widenedLow, widenedHigh) =
      widened(highFrame, ordinal, Some(lowAt), Some(highAt)) match
        case (f, l, Some(lo), Some(hi)) => (f, l, lo, hi)
        case _ => throw new IllegalStateException("bound ordinals are bound")
    val (lowCompared, lowFlag) = widenedFrame.bind(ColumnExpr.Compare(lowOp, leftAt, widenedLow))
    val (highCompared, highFlag) =
      lowCompared.bind(ColumnExpr.Compare(highOp, leftAt, widenedHigh))
    val join = if or then ColumnExpr.Or(lowFlag, highFlag) else ColumnExpr.And(lowFlag, highFlag)
    highCompared.bind(join)

  /**
   * Widen mixed int/long and int/long/decimal sides to one kind before comparing, as DuckDB does.
   * Int/long mixes become Int64; a decimal side takes every side to Decimal(18, max scale), with a
   * shorter decimal widened by a multiply by one (a decimal-to-decimal cast is not supported).
   * Nulls stay null through the cast or the product. Other kind mixes are left alone.
   */
  private def widened(
      frame: SqlConvert.Frame,
      left: Int,
      low: Option[Int],
      high: Option[Int],
  ): (SqlConvert.Frame, Int, Option[Int], Option[Int]) =
    val ordinals = left :: low.toList ::: high.toList
    val kinds = ordinals.map(ordinal => SqlConvert.kindAt(frame, ordinal))
    def isDecimal(kind: ColumnKind): Boolean = kind match
      case _: ColumnKind.Decimal => true
      case _ => false
    def numeric(kind: ColumnKind): Boolean = kind match
      case ColumnKind.Int32 | ColumnKind.Int64 | _: ColumnKind.Decimal => true
      case _ => false
    // A compare reads a decimal of more than 18 digits beside any decimal or int.
    if !kinds.forall(numeric) || kinds.distinct.size == 1 || SqlDecimal.common(kinds).isDefined
    then (frame, left, low, high)
    else if kinds.exists(isDecimal) then
      val scale = kinds.foldLeft(0) {
        case (best, ColumnKind.Decimal(_, found)) => math.max(best, found)
        case (best, _) => best
      }
      val target = ColumnKind.Decimal(DecimalRules.MaxPrecision, scale)
      def widenOne(current: SqlConvert.Frame, ordinal: Int): (SqlConvert.Frame, Int) =
        SqlConvert.kindAt(current, ordinal) match
          case ColumnKind.Int32 | ColumnKind.Int64 =>
            current.bind(ColumnExpr.Cast(ordinal, target))
          case ColumnKind.Decimal(precision, _) if precision < DecimalRules.MaxPrecision =>
            val gap = DecimalRules.MaxPrecision - precision
            val (withOne, one) =
              current.bind(ColumnExpr.Lit(ColumnLiteral.Decimal(gap, 0, 1L)))
            withOne.bind(ColumnExpr.Mul(ordinal, one))
          case _ => (current, ordinal)
      widenThree(frame, left, low, high, widenOne)
    else
      def widenOne(current: SqlConvert.Frame, ordinal: Int): (SqlConvert.Frame, Int) =
        if SqlConvert.kindAt(current, ordinal) == ColumnKind.Int32 then
          current.bind(ColumnExpr.Cast(ordinal, ColumnKind.Int64))
        else (current, ordinal)
      widenThree(frame, left, low, high, widenOne)

  private def widenThree(
      frame: SqlConvert.Frame,
      left: Int,
      low: Option[Int],
      high: Option[Int],
      widenOne: (SqlConvert.Frame, Int) => (SqlConvert.Frame, Int),
  ): (SqlConvert.Frame, Int, Option[Int], Option[Int]) =
    val (frame1, widenedLeft) = widenOne(frame, left)
    val (frame2, widenedLow) = low match
      case Some(at) =>
        val (next, widened) = widenOne(frame1, at)
        (next, Some(widened))
      case None => (frame1, None)
    val (frame3, widenedHigh) = high match
      case Some(at) =>
        val (next, widened) = widenOne(frame2, at)
        (next, Some(widened))
      case None => (frame2, None)
    (frame3, widenedLeft, widenedLow, widenedHigh)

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
        if column == ColumnKind.Binary || column == ColumnKind.Uuid then
          throw ScarletFailure.unsupported(s"between on $column is not supported")
        val foldedLow = SqlExpr.foldedLiteral(lowExpr, column)
        val foldedHigh = SqlExpr.foldedLiteral(highExpr, column)
        (foldedLow, foldedHigh) match
          case (Some(low), Some(high))
              if ColumnCompare(CompareOp.Ge, low)
                .allows(column) && ColumnCompare(CompareOp.Le, high).allows(column) =>
            Ends.Literals(Bounds(ordinal, low, high))
          case _ =>
            (kindOf(lowExpr, column), kindOf(highExpr, column)) match
              case (Some(lowKind), Some(highKind))
                  if lowKind == highKind && accepted(lowKind, column) &&
                    fits(column, lowExpr) && fits(column, highExpr) =>
                Ends.Literals(
                  Bounds(
                    ordinal,
                    valueOf(lowExpr, column, between),
                    valueOf(highExpr, column, between),
                  ),
                )
              case (Some(Kind.Number), Some(Kind.Number))
                  if fits(column, lowExpr) && fits(column, highExpr) =>
                column match
                  case _: ColumnKind.Decimal =>
                    Ends.Literals(
                      Bounds(
                        ordinal,
                        valueOf(lowExpr, column, between),
                        valueOf(highExpr, column, between),
                      ),
                    )
                  case _ => SqlConvert.unsupported(between)
              case _ if arithmetic(lowExpr) && arithmetic(highExpr) =>
                Ends.Computed(ordinal, lowExpr, highExpr)
              case _ if columnBound(lowExpr) || columnBound(highExpr) =>
                Ends.Placed(left, lowExpr, highExpr)
              case _ if scalarBound(lowExpr) || scalarBound(highExpr) =>
                Ends.Placed(left, lowExpr, highExpr)
              case _ => SqlConvert.unsupported(between)
      case None => Ends.Placed(left, lowExpr, highExpr)

  private def scalarBound(expr: Expression): Boolean =
    SqlConvert.unwrap(expr) match
      case _: ParenthesedSelect => true
      case _ => false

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
      case div: IntegerDivision =>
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
      case div: IntegerDivision =>
        arithmetic(div.getLeftExpression) && arithmetic(div.getRightExpression)
      case _ => false

  /** A number literal that types to the column kind without widening, so the fast path fits. */
  private def fits(column: ColumnKind, expr: Expression): Boolean = column match
    case ColumnKind.Int32 =>
      SqlConvert.unwrap(expr) match
        case value: LongValue =>
          value.getValue >= Int.MinValue && value.getValue <= Int.MaxValue
        case signed: SignedExpression =>
          signed.getExpression match
            case value: LongValue =>
              val bound = if signed.getSign == '-' then -value.getValue else value.getValue
              bound >= Int.MinValue && bound <= Int.MaxValue
            case _ => true
        case _ => true
    case _ => true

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
      case _: DoubleValue if column == ColumnKind.Float32 => Some(Kind.Number)
      case signed: SignedExpression =>
        val inner = signed.getExpression
        if inner == null then None
        else signedNumber(signed.getSign, inner, column)
      case param: JdbcParameter => parameterKind(param, column)
      case value: StringValue => stringKind(value, column)
      case cast: CastExpression if cast.isTime => Some(Kind.Time)
      case cast: CastExpression if cast.isDate || cast.isTimeStamp => Some(Kind.Date)
      case other if SqlDate.bindsTime(other) => Some(Kind.Time)
      case other if SqlDate.binds(other) => Some(Kind.Date)
      case _ => None

  /** A signed number. A fraction counts only beside Float32, where it becomes `toFloat`. */
  private def signedNumber(sign: Char, inner: Expression, column: ColumnKind): Option[Kind] =
    (sign, inner, column) match
      case ('-', _: LongValue, _) => Some(Kind.Number)
      case ('+' | '-', _: LongValue, ColumnKind.Float32) => Some(Kind.Number)
      case ('+' | '-', _: DoubleValue, ColumnKind.Float32) => Some(Kind.Number)
      case _ => None

  private def parameterKind(param: JdbcParameter, column: ColumnKind): Option[Kind] =
    SqlParams.betweenKind(SqlParams.get(param), column) match
      case Some("number") => Some(Kind.Number)
      case Some("text") => Some(Kind.Text)
      case Some("date") => Some(Kind.Date)
      case Some("time") => Some(Kind.Time)
      case _ => None

  private def stringKind(value: StringValue, column: ColumnKind): Option[Kind] =
    val text = value.getValue
    if text == null then None
    else if column == ColumnKind.Utf8 then Some(Kind.Text)
    else if column == ColumnKind.Time then if timeShaped(text) then Some(Kind.Time) else None
    else if dateShaped(text) then Some(Kind.Date)
    else None

  private def dateShaped(text: String): Boolean =
    text.length == 10 || DateRule.parseMicros(text).isDefined

  private def timeShaped(text: String): Boolean = DateRule.parseTime(text).isDefined

  private def accepted(bound: Kind, column: ColumnKind): Boolean = (bound, column) match
    case (
          Kind.Number,
          ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float32 | ColumnKind.Float64,
        ) =>
      true
    case (Kind.Text, ColumnKind.Utf8) => true
    case (Kind.Date, ColumnKind.Int32 | ColumnKind.Int64) => true
    case (Kind.Date, ColumnKind.Date | ColumnKind.Timestamp) => true
    case (Kind.Time, ColumnKind.Time) => true
    case _ => false

  private enum Ends:
    case Literals(bounds: Bounds)
    case Computed(column: Int, low: Expression, high: Expression)
    case Placed(left: Expression, low: Expression, high: Expression)

  private final case class Bounds(ordinal: Int, low: ColumnLiteral, high: ColumnLiteral)

  private enum Kind:
    case Number, Text, Date, Time
