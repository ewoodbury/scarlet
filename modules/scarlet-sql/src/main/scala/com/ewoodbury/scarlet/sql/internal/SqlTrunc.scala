package com.ewoodbury.scarlet.sql.internal

import net.sf.jsqlparser.expression.*

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

/**
 * `TRUNC(x)` and `TRUNC(x, d)` with a literal `d`, truncating toward zero. The result keeps the
 * input kind: an int or long drops the digits below `10^d` (nothing when `d` is not negative), a
 * float scales, truncates toward zero with floor or ceil by sign, and unscales, and a decimal
 * truncates the same way at the target scale and rebuilds the decimal. Other kinds and non-literal
 * `d` are refused.
 */
private[sql] object SqlTrunc:

  def mentioned(function: Function): Boolean =
    SqlString.named(function.getName, "trunc") && !function.isDistinct && !function.isUnique

  def bind(function: Function, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    SqlConvert.scalarFunction(function)
    SqlConvert.arguments(function) match
      case List(value) => bindOne(function, value, None, frame)
      case List(value, places) =>
        literalPlaces(places)
          .map(placesValue => bindOne(function, value, Some(placesValue), frame))
          .getOrElse(SqlConvert.unsupported(places))
      case _ => SqlConvert.unsupported(function)

  private def bindOne(
      function: Function,
      value: Expression,
      places: Option[Int],
      frame: SqlConvert.Frame,
  ): (SqlConvert.Frame, Int) =
    val (placed, ordinal) = SqlExpr.side(value, frame)
    val d = places.getOrElse(0)
    SqlConvert.kindAt(placed, ordinal) match
      case ColumnKind.Int32 if d < 0 => intTrunc(placed, ordinal, ColumnKind.Int32, -d)
      case ColumnKind.Int64 if d < 0 => intTrunc(placed, ordinal, ColumnKind.Int64, -d)
      case ColumnKind.Int32 | ColumnKind.Int64 => (placed, ordinal)
      case ColumnKind.Float32 =>
        if math.abs(d) > 38 then SqlConvert.unsupported(function)
        else floatTrunc(placed, ordinal, ColumnKind.Float32, d)
      case ColumnKind.Float64 =>
        if math.abs(d) > 38 then SqlConvert.unsupported(function)
        else floatTrunc(placed, ordinal, ColumnKind.Float64, d)
      case ColumnKind.Decimal(precision, scale) if d >= scale => (placed, ordinal)
      case ColumnKind.Decimal(precision, _) => decimalTrunc(placed, ordinal, precision, d)
      case other => throw ScarletFailure.unsupported(s"trunc of $other is not supported")

  /** A literal `d`: a long token, possibly signed. */
  private def literalPlaces(expr: Expression): Option[Int] = SqlConvert.unwrap(expr) match
    case value: LongValue => whole(value.getValue)
    case signed: SignedExpression if signed.getSign == '-' || signed.getSign == '+' =>
      signed.getExpression match
        case value: LongValue =>
          if signed.getSign == '-' then
            if value.getValue == Long.MinValue then None else whole(-value.getValue)
          else whole(value.getValue)
        case _ => None
    case _ => None

  private def whole(value: Long): Option[Int] =
    if value >= Int.MinValue && value <= Int.MaxValue then Some(value.toInt) else None

  /** `x` cut below `10^k`, in int64 when `kind` is int32 so the factor cannot overflow. */
  private def intTrunc(
      frame: SqlConvert.Frame,
      ordinal: Int,
      kind: ColumnKind,
      k: Int,
  ): (SqlConvert.Frame, Int) =
    if k >= 19 then zeroGuard(frame, ordinal, kind)
    else
      val (withFactor, factor) = frame.bind(ColumnExpr.Lit(ColumnLiteral.Int64(pow10(k))))
      kind match
        case ColumnKind.Int32 =>
          val (widened, wide) = withFactor.bind(ColumnExpr.Cast(ordinal, ColumnKind.Int64))
          val (quoted, quot) = widened.bind(ColumnExpr.Div(wide, factor))
          val (product, prod) = quoted.bind(ColumnExpr.Mul(quot, factor))
          product.bind(ColumnExpr.Cast(prod, ColumnKind.Int32))
        case _ =>
          val (quoted, quot) = withFactor.bind(ColumnExpr.Div(ordinal, factor))
          quoted.bind(ColumnExpr.Mul(quot, factor))

  /** Zero of `kind` when `ordinal` is present, null when it is not. */
  private def zeroGuard(
      frame: SqlConvert.Frame,
      ordinal: Int,
      kind: ColumnKind,
  ): (SqlConvert.Frame, Int) =
    val zero = kind match
      case ColumnKind.Int32 => ColumnLiteral.Int32(0)
      case _ => ColumnLiteral.Int64(0L)
    val (withZero, zeroAt) = frame.bind(ColumnExpr.Lit(zero))
    val (withNull, nullAt) = withZero.bind(ColumnExpr.IsNull(ordinal))
    withNull.bind(ColumnExpr.Case(nullAt, None, Some(zeroAt)))

  private def floatTrunc(
      frame: SqlConvert.Frame,
      ordinal: Int,
      kind: ColumnKind,
      d: Int,
  ): (SqlConvert.Frame, Int) =
    def factor: ColumnLiteral = kind match
      case ColumnKind.Float32 => ColumnLiteral.Float32(math.pow(10.0, math.abs(d)).toFloat)
      case _ => ColumnLiteral.Float64(math.pow(10.0, math.abs(d)))
    val (withFactor, at) = frame.bind(ColumnExpr.Lit(factor))
    val (scaled, scaledAt) =
      if d >= 0 then withFactor.bind(ColumnExpr.Mul(ordinal, at))
      else withFactor.bind(ColumnExpr.Div(ordinal, at))
    val (truncated, truncatedAt) = truncTowardZero(scaled, scaledAt)
    if d >= 0 then truncated.bind(ColumnExpr.Div(truncatedAt, at))
    else truncated.bind(ColumnExpr.Mul(truncatedAt, at))

  /**
   * A decimal cut to scale `t = max(0, d)`, keeping `precision`. `x` scaled by `10^t` truncates
   * through an int64 to `q`, then `q` is rebuilt at scale `t`: directly when `t` is 0, else by
   * multiplying by `10^-t`, which keeps `q` as the unscaled value.
   */
  private def decimalTrunc(
      frame: SqlConvert.Frame,
      ordinal: Int,
      precision: Int,
      d: Int,
  ): (SqlConvert.Frame, Int) =
    val t = math.max(0, d)
    val (withFactor, factor) =
      frame.bind(ColumnExpr.Lit(ColumnLiteral.Decimal(t + 1, 0, pow10(t))))
    val (scaled, scaledAt) = withFactor.bind(ColumnExpr.Mul(ordinal, factor))
    // Floor or ceil to scale 0 is exact, so the cast to int64 below only sees whole values.
    val (whole, wholeAt) = truncTowardZero(scaled, scaledAt)
    val (truncated, truncatedAt) = whole.bind(ColumnExpr.Cast(wholeAt, ColumnKind.Int64))
    val (withQ, q) =
      if d >= 0 then (truncated, truncatedAt)
      else
        val (withTen, ten) =
          truncated.bind(ColumnExpr.Lit(ColumnLiteral.Int64(pow10(-d))))
        val (quoted, quot) = withTen.bind(ColumnExpr.Div(truncatedAt, ten))
        val (product, prod) = quoted.bind(ColumnExpr.Mul(quot, ten))
        (product, prod)
    if t == 0 then withQ.bind(ColumnExpr.Cast(q, ColumnKind.Decimal(precision, 0)))
    else
      val (withUnit, unit) = withQ.bind(ColumnExpr.Lit(ColumnLiteral.Decimal(1, t, 1L)))
      withUnit.bind(ColumnExpr.Mul(q, unit))

  /** The value toward zero: floor when it is not negative, ceil when it is. A null stays null. */
  private def truncTowardZero(
      frame: SqlConvert.Frame,
      ordinal: Int,
  ): (SqlConvert.Frame, Int) =
    val (signed, signAt) = frame.bind(ColumnExpr.Sign(ordinal))
    val (withZero, zeroAt) = signed.bind(ColumnExpr.Lit(ColumnLiteral.Int32(0)))
    val (negative, negAt) = withZero.bind(ColumnExpr.Compare(CompareOp.Lt, signAt, zeroAt))
    val (floored, floorAt) = negative.bind(ColumnExpr.Floor(ordinal))
    val (ceiled, ceilAt) = floored.bind(ColumnExpr.Ceil(ordinal))
    ceiled.bind(ColumnExpr.Case(negAt, Some(ceilAt), Some(floorAt)))

  private def pow10(n: Int): Long = if n <= 0 then 1L else 10L * pow10(n - 1)
