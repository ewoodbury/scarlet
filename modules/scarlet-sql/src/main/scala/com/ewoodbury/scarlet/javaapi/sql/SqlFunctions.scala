package com.ewoodbury.scarlet.javaapi.sql

import java.util.Locale

import com.ewoodbury.scarlet.core.internal.{DecimalRules, UserFunction, UserType}
import com.ewoodbury.scarlet.sql.internal.SqlBuiltins

/**
 * An immutable set of Java scalar functions belonging to one SQL engine.
 *
 * Names ignore case, as in SQL. A set is validated when `build()` runs: overloaded or missing
 * methods, unsupported types, argument counts above eight, a missing `decimalResult` for a
 * `BigDecimal` result, `acceptNulls()` on an all-primitive function, duplicate names, and names of
 * built-in SQL functions are refused there. Argument conversions are checked when a statement is
 * bound, not here. There is no global registry; two engines can hold different sets at once.
 */
final class SqlFunctions private[javaapi] (
    private val functions: Map[String, UserFunction],
    private val spellings: Map[String, String],
):

  /** The registered names in the spelling given to `add`. */
  def names(): Array[String] = spellings.values.toArray

  private[scarlet] def find(name: String): Option[UserFunction] =
    if name == null then None
    else functions.get(name.toLowerCase(Locale.ENGLISH))

  private[scarlet] def namesLower: Set[String] = functions.keySet

  private[scarlet] def isEmpty: Boolean = functions.isEmpty

  private[scarlet] def allDeterministic: Boolean = functions.values.forall(_.deterministic)

object SqlFunctions:

  private[scarlet] val empty: SqlFunctions =
    new SqlFunctions(Map.empty, Map.empty)

  /** Starts a builder with an empty function set. */
  def builder(): Builder = new Builder(Vector.empty)

  /** Builds one immutable set. */
  final class Builder private[javaapi] (entries: Vector[(String, SqlFunction)]):

    /** Adds `function` under `name`. The name is checked when the set is built. */
    def add(name: String, function: SqlFunction): Builder =
      val checkedName = Option(name).getOrElse(
        throw new IllegalArgumentException("SQL function name must not be null"),
      )
      val checkedFunction = Option(function).getOrElse(
        throw new IllegalArgumentException(s"SQL function $checkedName must not be null"),
      )
      new Builder(entries :+ (checkedName, checkedFunction))

    /** Validates every function and returns the immutable set. */
    def build(): SqlFunctions =
      val compiled = entries.foldLeft(Map.empty[String, UserFunction]) {
        case (done, (name, function)) =>
          val key = name.toLowerCase(Locale.ENGLISH)
          if name.isEmpty then
            throw new IllegalArgumentException("a SQL function name must not be empty")
          if SqlBuiltins.contains(name) then
            throw new IllegalArgumentException(s"SQL function name $name is a built-in function")
          if done.contains(key) then
            throw new IllegalArgumentException(s"SQL function name $name is registered twice")
          val user = compile(name, function.raw)
          done + (key -> user)
      }
      val spellings = entries.map((name, _) => (name.toLowerCase(Locale.ENGLISH), name)).toMap
      new SqlFunctions(compiled, spellings)

  private[scarlet] def compile(name: String, raw: SqlFunction.Raw): UserFunction =
    raw.resolutionError match
      case Some(message) => throw new IllegalArgumentException(message)
      case None => ()
    val handle = raw.handle.getOrElse(
      throw new IllegalArgumentException(s"SQL function $name has no method handle"),
    )
    val methodType = handle.`type`()
    val parameters = methodType.parameterCount
    if parameters < 0 || parameters > 8 then
      throw new IllegalArgumentException(
        s"SQL function $name has $parameters parameters; at most 8 are supported",
      )
    val arguments = UserType.parameters(methodType, parameters) match
      case Right(found) => found
      case Left(badType) =>
        throw new IllegalArgumentException(
          s"SQL function $name has unsupported parameter type $badType",
        )
    val result = UserType.of(methodType.returnType) match
      case Right(found) => found
      case Left(badType) =>
        throw new IllegalArgumentException(
          s"SQL function $name has unsupported result type $badType",
        )
    if raw.acceptNulls && arguments.forall(_.primitive) then
      throw new IllegalArgumentException(
        s"SQL function $name has only primitive parameters; acceptNulls has no effect",
      )
    val decimal = raw.decimal
    if result == UserType.Decimal then
      decimal match
        case None =>
          throw new IllegalArgumentException(
            s"SQL function $name returns BigDecimal; call decimalResult(precision, scale)",
          )
        case Some((precision, scale)) =>
          try DecimalRules.checkInput(precision, scale)
          catch
            case failed: IllegalArgumentException =>
              throw new IllegalArgumentException(
                s"SQL function $name decimalResult is invalid: ${failed.getMessage}",
                failed,
              )
    else if decimal.isDefined then
      throw new IllegalArgumentException(
        s"SQL function $name does not return BigDecimal; decimalResult does not apply",
      )
    new UserFunction(
      name,
      handle,
      arguments,
      result,
      if result == UserType.Decimal then decimal else None,
      raw.acceptNulls,
      raw.deterministic,
    )
