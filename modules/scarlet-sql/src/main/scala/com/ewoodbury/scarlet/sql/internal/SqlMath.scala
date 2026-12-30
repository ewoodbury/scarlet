package com.ewoodbury.scarlet.sql.internal

import java.util.Locale

import net.sf.jsqlparser.expression.*

import com.ewoodbury.scarlet.core.ColumnKind
import com.ewoodbury.scarlet.core.internal.{ColumnExpr, ColumnLiteral, ScarletFailure}

/**
 * `SQRT`, `LN`, `LOG10`, `LOG2`, `CBRT`, and `EXP` of one int or float, `POWER` / `POW` and
 * base-`LOG` of two, and `PI()` with no arguments, always `DOUBLE`. Domain violations keep the
 * `Math` result: a negative square root or logarithm and a negative base to a fractional power are
 * NaN, a zero logarithm is negative infinity, and a zero base to a negative power is infinity, as
 * DuckDB returns. A null input stays null.
 */
private[sql] object SqlMath:

  def mentioned(function: Function): Boolean =
    val name = function.getName
    name != null && (name.toLowerCase(Locale.ROOT) match
      case "sqrt" | "ln" | "log10" | "log2" | "cbrt" | "exp" | "power" | "pow" | "log" | "pi" =>
        true
      case _ => false
    )

  def bind(function: Function, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    SqlConvert.scalarFunction(function)
    if !mentioned(function) then SqlConvert.unsupported(function)
    function.getName.toLowerCase(Locale.ROOT) match
      case "pi" => bindPi(function, frame)
      case "sqrt" => bindUnary(function, frame, ColumnExpr.Sqrt.apply)
      case "ln" => bindUnary(function, frame, ColumnExpr.Ln.apply)
      case "log10" => bindUnary(function, frame, ColumnExpr.Log10.apply)
      case "log2" => bindUnary(function, frame, ColumnExpr.Log2.apply)
      case "cbrt" => bindUnary(function, frame, ColumnExpr.Cbrt.apply)
      case "exp" => bindUnary(function, frame, ColumnExpr.Exp.apply)
      case "power" | "pow" => bindBinary(function, frame, ColumnExpr.Power.apply)
      case _ => bindLog(function, frame)

  private def bindPi(
      function: Function,
      frame: SqlConvert.Frame,
  ): (SqlConvert.Frame, Int) =
    if function.getNamedParameters != null then SqlConvert.unsupported(function)
    SqlConvert.arguments(function) match
      case Nil => frame.bind(ColumnExpr.Lit(ColumnLiteral.Float64(Math.PI)))
      case _ => SqlConvert.unsupported(function)

  private def bindUnary(
      function: Function,
      frame: SqlConvert.Frame,
      builder: Int => ColumnExpr,
  ): (SqlConvert.Frame, Int) =
    if function.getNamedParameters != null then SqlConvert.unsupported(function)
    SqlConvert.arguments(function) match
      case List(only) =>
        val (placed, ordinal) = SqlExpr.side(only, frame)
        val kind = SqlConvert.kindAt(placed, ordinal)
        if mathInput(kind) || decimalKind(kind) then
          val (widened, at) = widen(placed, ordinal, kind)
          widened.bind(builder(at))
        else throw ScarletFailure.unsupported(s"${function.getName} of $kind is not supported")
      case _ => SqlConvert.unsupported(function)

  /** `LOG(x)` is base 10; `LOG(base, x)` takes the base first, as DuckDB does. */
  private def bindLog(
      function: Function,
      frame: SqlConvert.Frame,
  ): (SqlConvert.Frame, Int) =
    if function.getNamedParameters != null then SqlConvert.unsupported(function)
    SqlConvert.arguments(function) match
      case List(_) => bindUnary(function, frame, ColumnExpr.Log10.apply)
      case List(_, _) => bindBinary(function, frame, ColumnExpr.LogBase.apply)
      case _ => SqlConvert.unsupported(function)

  private def bindBinary(
      function: Function,
      frame: SqlConvert.Frame,
      builder: (Int, Int) => ColumnExpr,
  ): (SqlConvert.Frame, Int) =
    if function.getNamedParameters != null then SqlConvert.unsupported(function)
    SqlConvert.arguments(function) match
      case List(first, second) =>
        val (placed, left) = SqlExpr.side(first, frame)
        val (checked, right) = SqlExpr.side(second, placed)
        val leftKind = SqlConvert.kindAt(checked, left)
        val rightKind = SqlConvert.kindAt(checked, right)
        if (mathInput(leftKind) || decimalKind(leftKind)) &&
          (mathInput(rightKind) || decimalKind(rightKind))
        then
          val (leftWidened, widenedLeft) = widen(checked, left, leftKind)
          val (finalFrame, widenedRight) = widen(leftWidened, right, rightKind)
          finalFrame.bind(builder(widenedLeft, widenedRight))
        else
          throw ScarletFailure.unsupported(
            s"${function.getName} of $leftKind and $rightKind is not supported",
          )
      case _ => SqlConvert.unsupported(function)

  private def mathInput(kind: ColumnKind): Boolean = kind match
    case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float32 | ColumnKind.Float64 => true
    case _ => false

  private def decimalKind(kind: ColumnKind): Boolean = kind match
    case ColumnKind.Decimal(_, _) => true
    case _ => false

  /** Widen a decimal operand to `DOUBLE`, as DuckDB does; other kinds stay put. */
  private def widen(
      frame: SqlConvert.Frame,
      ordinal: Int,
      kind: ColumnKind,
  ): (SqlConvert.Frame, Int) =
    if decimalKind(kind) then frame.bind(ColumnExpr.Cast(ordinal, ColumnKind.Float64))
    else (frame, ordinal)
