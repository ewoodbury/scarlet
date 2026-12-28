package com.ewoodbury.scarlet.sql.internal

import net.sf.jsqlparser.expression.*

import com.ewoodbury.scarlet.core.ColumnKind
import com.ewoodbury.scarlet.core.internal.{ColumnExpr, ScarletFailure}

/**
 * `SQRT`, `LN`, `LOG10`, and `EXP` of one int or float, and `POWER` / `POW` of two, always
 * `DOUBLE`. Domain violations keep the `Math` result: a negative square root or logarithm and a
 * negative base to a fractional power are NaN, a zero logarithm is negative infinity, and a zero
 * base to a negative power is infinity, as DuckDB returns. A null input stays null.
 */
private[sql] object SqlMath:

  private val unary: Vector[(Vector[String], Int => ColumnExpr)] = Vector(
    (Vector("sqrt"), ColumnExpr.Sqrt.apply),
    (Vector("ln"), ColumnExpr.Ln.apply),
    (Vector("log10"), ColumnExpr.Log10.apply),
    (Vector("exp"), ColumnExpr.Exp.apply),
  )

  private val binary: Vector[(Vector[String], (Int, Int) => ColumnExpr)] = Vector(
    (Vector("power", "pow"), ColumnExpr.Power.apply),
  )

  def mentioned(function: Function): Boolean =
    val name = function.getName
    unary.exists(names => names._1.exists(SqlString.named(name, _))) ||
    binary.exists(names => names._1.exists(SqlString.named(name, _)))

  def bind(function: Function, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    SqlConvert.scalarFunction(function)
    if !mentioned(function) then SqlConvert.unsupported(function)
    val name = function.getName
    unary.collectFirst {
      case (names, builder) if names.exists(SqlString.named(name, _)) =>
        bindUnary(function, frame, builder)
    } match
      case Some(bound) => bound
      case None => bindBinary(function, frame)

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

  private def bindBinary(
      function: Function,
      frame: SqlConvert.Frame,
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
          finalFrame.bind(ColumnExpr.Power(widenedLeft, widenedRight))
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
