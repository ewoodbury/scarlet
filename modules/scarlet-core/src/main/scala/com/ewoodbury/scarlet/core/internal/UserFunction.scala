package com.ewoodbury.scarlet.core.internal

import java.lang.invoke.{MethodHandle, MethodType}
import java.math.BigDecimal
import java.time.{Instant, LocalDate, LocalTime}
import java.util.UUID
import java.util.concurrent.atomic.AtomicReference

import com.ewoodbury.scarlet.core.ColumnKind

/**
 * One scalar type a SQL user function can declare. The Java class is the exact parameter or return
 * class a [[MethodHandle]] must use; the kind is the column kind it reads or produces.
 */
private[scarlet] enum UserType(val javaClass: Class[?]):
  case Int extends UserType(java.lang.Integer.TYPE)
  case Long extends UserType(java.lang.Long.TYPE)
  case Float extends UserType(java.lang.Float.TYPE)
  case Double extends UserType(java.lang.Double.TYPE)
  case Bool extends UserType(java.lang.Boolean.TYPE)
  case Text extends UserType(classOf[String])
  case Date extends UserType(classOf[LocalDate])
  case Timestamp extends UserType(classOf[Instant])
  case Time extends UserType(classOf[LocalTime])
  case Decimal extends UserType(classOf[BigDecimal])
  case Binary extends UserType(classOf[Array[Byte]])
  case Uuid extends UserType(classOf[UUID])

  /** SQL-facing label for mismatch text. */
  def label: String = this match
    case Int => "int"
    case Long => "long"
    case Float => "float"
    case Double => "double"
    case Bool => "boolean"
    case Text => "String"
    case Date => "LocalDate"
    case Timestamp => "Instant"
    case Time => "LocalTime"
    case Decimal => "BigDecimal"
    case Binary => "byte[]"
    case Uuid => "UUID"

  /** True for a parameter the JVM passes as a Java primitive. */
  def primitive: Boolean = this match
    case Int | Long | Float | Double | Bool => true
    case _ => false

  /**
   * Column kind for this type. A decimal type has no single kind without a declared result
   * precision and scale; callers supply the kind through [[UserFunction]].
   */
  def kindOf(decimal: Option[(Int, Int)]): ColumnKind = this match
    case Int => ColumnKind.Int32
    case Long => ColumnKind.Int64
    case Float => ColumnKind.Float32
    case Double => ColumnKind.Float64
    case Bool => ColumnKind.Bool
    case Text => ColumnKind.Utf8
    case Date => ColumnKind.Date
    case Timestamp => ColumnKind.Timestamp
    case Time => ColumnKind.Time
    case Decimal =>
      decimal match
        case Some((precision, scale)) => ColumnKind.Decimal(precision, scale)
        case None => ColumnKind.Decimal(DecimalRules.MaxPrecision, 0)
    case Binary => ColumnKind.Binary
    case Uuid => ColumnKind.Uuid

private[scarlet] object UserType:

  /** The supported type of one Java class, or the class name when it is not supported. */
  def of(javaClass: Class[?]): Either[String, UserType] =
    val found: Option[UserType] =
      if javaClass == java.lang.Integer.TYPE then Some(Int)
      else if javaClass == java.lang.Long.TYPE then Some(Long)
      else if javaClass == java.lang.Float.TYPE then Some(Float)
      else if javaClass == java.lang.Double.TYPE then Some(Double)
      else if javaClass == java.lang.Boolean.TYPE then Some(Bool)
      else if javaClass == classOf[String] then Some(Text)
      else if javaClass == classOf[LocalDate] then Some(Date)
      else if javaClass == classOf[Instant] then Some(Timestamp)
      else if javaClass == classOf[LocalTime] then Some(Time)
      else if javaClass == classOf[BigDecimal] then Some(Decimal)
      else if javaClass == classOf[Array[Byte]] then Some(Binary)
      else if javaClass == classOf[UUID] then Some(Uuid)
      else None
    found match
      case Some(kind) => Right[String, UserType](kind)
      case None => Left[String, UserType](javaClass.getName)

  /** The list of Java parameter classes as user types, or the first unsupported class. */
  def parameters(methodType: MethodType, arity: Int): Either[String, Vector[UserType]] =
    if methodType.parameterCount != arity then
      Left[String, Vector[UserType]](
        s"method has ${methodType.parameterCount} parameters, expected $arity",
      )
    else
      (0 until arity).foldLeft[Either[String, Vector[UserType]]](
        Right[String, Vector[UserType]](Vector.empty[UserType]),
      ) { (done, index) =>
        done.flatMap { types =>
          of(methodType.parameterType(index)).map(found => types :+ found)
        }
      }

/**
 * One resolved user scalar function: its exact JVM handle, the declared SQL types, and the options
 * fixed when the set was built.
 *
 * A function is compared by identity. Two sets with functions of the same name never share a
 * cached plan or call each other. The handle is called from several threads at once; callers must
 * not mutate shared state without their own synchronization.
 */
@SuppressWarnings(Array("org.wartremover.warts.Null"))
private[scarlet] final class UserFunction(
    val name: String,
    val handle: MethodHandle,
    val arguments: Vector[UserType],
    val result: UserType,
    val resultDecimal: Option[(Int, Int)],
    val acceptNulls: Boolean,
    val deterministic: Boolean,
):

  /** Column kind appended by this function. */
  val resultKind: ColumnKind =
    result.kindOf(resultDecimal)

  /** True when any parameter is a Java primitive. A primitive null never reaches the handle. */
  def hasPrimitiveParameter: Boolean = arguments.exists(_.primitive)

  /** True when every parameter is a Java primitive (vacuously true for a zero-argument call). */
  def allPrimitiveParameters: Boolean = arguments.forall(_.primitive)

  /** Error text with the function name and original cause, preserving [[Error]]. */
  def failure(cause: Throwable): Throwable =
    cause match
      case error: Error => error
      case other => ScarletFailure.user(s"function ${name} failed: ${other}", other)

  /**
   * The column kind the `index` argument is passed as, or [None] when `actual` needs a conversion
   * that is not one of the built-in lossless pairs. The cast target is the returned kind; a target
   * equal to `actual` needs no cast.
   */
  def argumentTarget(index: Int, actual: ColumnKind): Option[ColumnKind] =
    arguments.lift(index).flatMap(expected => targetFor(expected, actual))

  private def targetFor(expected: UserType, actual: ColumnKind): Option[ColumnKind] =
    (expected, actual) match
      case (UserType.Int, ColumnKind.Int32) => Some(ColumnKind.Int32)
      case (UserType.Long, ColumnKind.Int32) => Some(ColumnKind.Int64)
      case (UserType.Long, ColumnKind.Int64) => Some(ColumnKind.Int64)
      case (UserType.Float, ColumnKind.Float32) => Some(ColumnKind.Float32)
      case (UserType.Double, ColumnKind.Int32) => Some(ColumnKind.Float64)
      case (UserType.Double, ColumnKind.Float64) => Some(ColumnKind.Float64)
      case (UserType.Bool, ColumnKind.Bool) => Some(ColumnKind.Bool)
      case (UserType.Text, ColumnKind.Utf8) => Some(ColumnKind.Utf8)
      case (UserType.Date, ColumnKind.Date) => Some(ColumnKind.Date)
      case (UserType.Timestamp, ColumnKind.Timestamp) => Some(ColumnKind.Timestamp)
      case (UserType.Time, ColumnKind.Time) => Some(ColumnKind.Time)
      case (UserType.Decimal, ColumnKind.Decimal(_, _)) => Some(actual)
      case (UserType.Binary, ColumnKind.Binary) => Some(ColumnKind.Binary)
      case (UserType.Uuid, ColumnKind.Uuid) => Some(ColumnKind.Uuid)
      case _ => None

  /** The label used in argument-refusal text. */
  def expectedLabel: String = arguments.map(_.label).mkString("(", ", ", ")")

  /** True when `actual` has to be cast before the call. */
  def needsCast(index: Int, actual: ColumnKind): Boolean =
    argumentTarget(index, actual).exists(target => target != actual)

  // The per-function loop is cached with this function object, so the hidden class and the
  // application class loader it belongs to can be collected when the set and its plans are gone.
  private val loopCache = new AtomicReference[AnyRef](null)

  def cachedLoop: AnyRef = loopCache.get()

  def cacheLoop(loop: AnyRef): AnyRef =
    val previous = loopCache.getAndSet(loop)
    if previous == null then loop else previous
