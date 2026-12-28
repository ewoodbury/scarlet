package com.ewoodbury.scarlet.sql.internal

import net.sf.jsqlparser.expression.{Expression, Function, LongValue, SignedExpression}

import com.ewoodbury.scarlet.core.ColumnKind
import com.ewoodbury.scarlet.core.internal.{ColumnExpr, ScarletFailure}

/**
 * `ROUND(x)` and `ROUND(x, d)`: half away from zero to `d` fractional digits, a negative `d`
 * rounding to tens. `d` defaults to 0 and is an integer literal in -18..18; a non-literal or
 * out-of-range count is refused. An integer keeps its kind, as do float and decimal inputs; a
 * decimal result keeps its precision at a scale capped by its input scale. A null input stays
 * null, as every `ColumnExpr` compute does.
 */
private[sql] object SqlRound:

  def mentioned(function: Function): Boolean =
    SqlString.named(function.getName, "round")

  def bind(function: Function, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    SqlConvert.scalarFunction(function)
    if !mentioned(function) then SqlConvert.unsupported(function)
    SqlConvert.arguments(function) match
      case List(source) => place(source, 0, frame)
      case List(source, digitsExpr) =>
        digits(digitsExpr)
          .map(place(source, _, frame))
          .getOrElse(SqlConvert.unsupported(digitsExpr))
      case _ => SqlConvert.unsupported(function)

  private def place(
      source: Expression,
      digits: Int,
      frame: SqlConvert.Frame,
  ): (SqlConvert.Frame, Int) =
    val (placed, ordinal) = SqlExpr.side(source, frame)
    SqlConvert.kindAt(placed, ordinal) match
      case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float32 | ColumnKind.Float64 |
          ColumnKind.Decimal(_, _) =>
        placed.bind(ColumnExpr.Round(ordinal, digits))
      case other => throw ScarletFailure.unsupported(s"round of $other is not supported")

  private def digits(expr: Expression): Option[Int] =
    SqlConvert.unwrap(expr) match
      case literal: LongValue => inRange(literal.getValue)
      case signed: SignedExpression if signed.getSign == '-' || signed.getSign == '+' =>
        signed.getExpression match
          case literal: LongValue =>
            inRange(if signed.getSign == '-' then -literal.getValue else literal.getValue)
          case _ => None
      case _ => None

  private def inRange(value: Long): Option[Int] =
    if value >= -18L && value <= 18L then Some(value.toInt) else None
