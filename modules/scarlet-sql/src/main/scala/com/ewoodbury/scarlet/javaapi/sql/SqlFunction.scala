package com.ewoodbury.scarlet.javaapi.sql

import java.lang.invoke.{MethodHandle, MethodHandles, MethodType}
import java.util.concurrent.ConcurrentHashMap

import com.ewoodbury.scarlet.core.internal.{ScarletFailure, UserFunction}

/**
 * One Java scalar function to register with a SQL engine.
 *
 * Build a value from a static method (`of(lookup, owner, method)`), an overloaded static method
 * (`of(lookup, owner, method, methodType)`), or any bound {@link MethodHandle} (`of(handle)`),
 * including an instance method bound to one object or a Scala object method. The SQL types come
 * from the method's exact JVM signature. Supported parameter and result types are `int`, `long`,
 * `float`, `double`, `boolean`, `String`, `LocalDate`, `Instant`, `LocalTime`, `BigDecimal`,
 * `UUID`, and `byte[]`.
 *
 * The options return a new immutable value:
 *
 * {{{
 * SqlFunction risk = SqlFunction.of(MethodHandles.lookup(), Fraud.class, "risk")
 *     .acceptNulls();
 * SqlFunctions functions = SqlFunctions.builder().add("risk", risk).build();
 * }}}
 *
 * A function is assumed deterministic unless `notDeterministic()` is set. It is called from
 * several query threads at once; the method must be safe for concurrent calls. A primitive null
 * argument gives a null result without a call. By default an object null argument does the same;
 * `acceptNulls()` passes the Java null to object-typed parameters instead. Every parameter being
 * primitive makes `acceptNulls()` meaningless, and the set refuses it when built.
 */
final class SqlFunction private[javaapi] (private[javaapi] val raw: SqlFunction.Raw):

  private[javaapi] val resolved =
    new ConcurrentHashMap[String, com.ewoodbury.scarlet.core.internal.UserFunction]()

  /** Pass Java null to object-typed parameters instead of skipping the call. */
  def acceptNulls(): SqlFunction =
    new SqlFunction(raw.copy(acceptNulls = true))

  /**
   * Mark this function as not deterministic; the planner will not move, merge, fold or repeat it.
   */
  def notDeterministic(): SqlFunction =
    new SqlFunction(raw.copy(deterministic = false))

  /** Declare the precision and scale of a BigDecimal result. */
  def decimalResult(precision: Int, scale: Int): SqlFunction =
    new SqlFunction(raw.copy(decimal = Some((precision, scale))))

object SqlFunction:

  private[javaapi] final case class Raw(
      handle: Option[MethodHandle],
      resolutionError: Option[String],
      acceptNulls: Boolean,
      deterministic: Boolean,
      decimal: Option[(Int, Int)],
  )

  /** A static method whose name is not overloaded reaches a method handle without a MethodType. */
  def of(lookup: MethodHandles.Lookup, owner: Class[?], method: String): SqlFunction =
    val checkedLookup = requireNonNull(lookup, "lookup")
    val checkedOwner = requireNonNull(owner, "owner")
    val checkedMethod = requireNonNull(method, "method")
    val found =
      checkedOwner.getDeclaredMethods.filter(candidate => candidate.getName == checkedMethod)
    val raw =
      found.length match
        case 1 =>
          val candidate = found(0)
          val kind = MethodType.methodType(candidate.getReturnType, candidate.getParameterTypes)
          resolveStatic(checkedLookup, checkedOwner, checkedMethod, kind)
        case 0 =>
          Raw(
            None,
            Some(s"method $method was not found on ${owner.getName}"),
            acceptNulls = false,
            deterministic = true,
            decimal = None,
          )
        case _ =>
          Raw(
            None,
            Some(
              s"method $method on ${owner.getName} is overloaded; pass a MethodType with " +
                "SqlFunction.of(lookup, owner, method, methodType) to pick one",
            ),
            acceptNulls = false,
            deterministic = true,
            decimal = None,
          )
    new SqlFunction(raw)

  /** One static method including its exact JVM overload signature. */
  def of(
      lookup: MethodHandles.Lookup,
      owner: Class[?],
      method: String,
      methodType: MethodType,
  ): SqlFunction =
    new SqlFunction(
      resolveStatic(
        requireNonNull(lookup, "lookup"),
        requireNonNull(owner, "owner"),
        requireNonNull(method, "method"),
        requireNonNull(methodType, "methodType"),
      ),
    )

  /** Resolves this value to the compiled internal function used by SQL and dataset plans. */
  private[scarlet] def resolve(name: String, function: SqlFunction): UserFunction =
    Option(function.resolved.get(name)) match
      case Some(found) => found
      case None =>
        val compiled = SqlFunctions.compile(name, function.raw)
        Option(function.resolved.putIfAbsent(name, compiled)).getOrElse(compiled)

  /** Any method handle, including a bound instance method or a Scala object method. */
  def of(handle: MethodHandle): SqlFunction =
    val checked = requireNonNull(handle, "handle")
    new SqlFunction(
      Raw(
        Some(checked),
        None,
        acceptNulls = false,
        deterministic = true,
        decimal = None,
      ),
    )

  private def resolveStatic(
      lookup: MethodHandles.Lookup,
      owner: Class[?],
      method: String,
      methodType: MethodType,
  ): Raw =
    try
      val handle = lookup.findStatic(owner, method, methodType)
      Raw(Some(handle), None, acceptNulls = false, deterministic = true, decimal = None)
    catch
      case failed: ReflectiveOperationException =>
        Raw(
          None,
          Some(s"cannot find static method ${owner.getName}.$method: ${failed.getMessage}"),
          acceptNulls = false,
          deterministic = true,
          decimal = None,
        )
      case failed: IllegalArgumentException =>
        Raw(
          None,
          Some(s"cannot access static method ${owner.getName}.$method: ${failed.getMessage}"),
          acceptNulls = false,
          deterministic = true,
          decimal = None,
        )

  private def requireNonNull[A](value: A, label: String): A =
    Option(value).getOrElse(
      throw ScarletFailure.user(s"SQL function $label must not be null"),
    )
