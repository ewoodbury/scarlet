package com.ewoodbury.scarlet.sql.internal

import java.util.Locale

import net.sf.jsqlparser.expression.{
  Expression,
  ExpressionVisitorAdapter,
  Function,
  StringValue,
  TrimFunction,
}

import com.ewoodbury.scarlet.core.internal.*

/**
 * A scalar call to a user function registered on the SQL engine.
 *
 * The function name is matched case-insensitively against the active engine set. Argument
 * conversions are checked here: only an exact kind, `int` to `long`, and `int` to `double` pass; a
 * decimal argument is accepted by a BigDecimal parameter at its own scale. A null argument binds a
 * null of the parameter's kind and never calls the function. The call records the frame's active
 * row mask so a function inside an unchosen CASE arm runs only on selected rows. User functions
 * inside COALESCE and NULLIF are refused in this version; CASE uses the mask.
 */
private[sql] object SqlUserCall:

  def mentioned(function: Function): Boolean =
    val name = function.getName
    SqlConvert.userFunctions.value.exists(_.find(name).isDefined)

  def contains(expr: Expression): Boolean =
    SqlConvert.userFunctions.value match
      case None => false
      case Some(functions) if functions.namesLower.isEmpty => false
      case Some(functions) =>
        val scan = new Finder(functions.namesLower)
        val _ = expr.accept(scan, ())
        scan.found

  def bind(function: Function, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    bindWith(frame, function, bindArgument)

  def bindWith(
      frame: SqlConvert.Frame,
      function: Function,
      binder: (SqlConvert.Frame, Expression, UserFunction, Int) => (SqlConvert.Frame, Int),
  ): (SqlConvert.Frame, Int) =
    SqlConvert.scalarFunction(function)
    if function.getNamedParameters != null then SqlConvert.unsupported(function)
    val name = function.getName
    val user = SqlConvert.userFunctions.value
      .flatMap(_.find(name))
      .getOrElse(SqlConvert.unsupported(function))
    val supplied = SqlConvert.arguments(function)
    if supplied.length != user.arguments.length then
      throw ScarletFailure.user(
        s"function ${user.name} expects ${user.arguments.length} arguments, found ${supplied.length}",
      )
    val (withArgs, ordinals) =
      supplied.zipWithIndex.foldLeft((frame, Vector.empty[Int])) {
        case ((current, acc), (argument, index)) =>
          val (next, ordinal) = binder(current, argument, user, index)
          (next, acc :+ ordinal)
      }
    withArgs.bind(ColumnExpr.UserCall(user, ordinals, withArgs.userMask))

  private def bindArgument(
      frame: SqlConvert.Frame,
      argument: Expression,
      user: UserFunction,
      index: Int,
  ): (SqlConvert.Frame, Int) =
    val expected = user.arguments.lift(index).getOrElse(SqlConvert.unsupported(argument))
    if SqlParams.isNull(argument) then nullArgument(frame, expected)
    else
      val (placed, raw) = SqlConvert.unwrap(argument) match
        case value: StringValue if expected == UserType.Text =>
          frame.bind(ColumnExpr.Lit(ColumnLiteral.Utf8(value.getValue)))
        case _ => SqlExpr.side(argument, frame)
      coerce(placed, raw, SqlConvert.kindAt(placed, raw), user, index)

  private[sql] def nullArgument(
      frame: SqlConvert.Frame,
      expected: UserType,
  ): (SqlConvert.Frame, Int) =
    val kind =
      expected.kindOf(
        if expected == UserType.Decimal then Some(DecimalRules.MaxPrecision -> 0) else None,
      )
    SqlParams.nullColumn(kind, frame)

  private[sql] def coerce(
      frame: SqlConvert.Frame,
      ordinal: Int,
      actual: com.ewoodbury.scarlet.core.ColumnKind,
      user: UserFunction,
      index: Int,
  ): (SqlConvert.Frame, Int) =
    val expected = user.arguments
      .lift(index)
      .getOrElse(
        throw ScarletFailure.user(s"function ${user.name} has no argument ${index + 1}"),
      )
    user.argumentTarget(index, actual) match
      case Some(target) =>
        if target == actual then (frame, ordinal)
        else frame.bind(ColumnExpr.Cast(ordinal, target))
      case None =>
        throw ScarletFailure.unsupported(
          s"function ${user.name} argument ${index + 1} is $actual; expected ${expected.label}",
        )

  @SuppressWarnings(Array("org.wartremover.warts.Var", "org.wartremover.warts.Null"))
  private final class Finder(names: Set[String]) extends ExpressionVisitorAdapter[Unit]:
    var found = false

    override def visit[S](function: Function, context: S): Unit =
      val name = function.getName
      if name != null && names.contains(name.toLowerCase(Locale.ENGLISH)) then found = true
      super.visit(function, context)

    override def visit[S](trim: TrimFunction, context: S): Unit =
      SqlString.inputs(trim).foreach(expr => { val _ = expr.accept(this, context) })
