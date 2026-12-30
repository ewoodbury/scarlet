package com.ewoodbury.scarlet.sql.internal

import java.util.Locale

import net.sf.jsqlparser.expression.{Expression, Function, StringValue}

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{
  ColumnExpr,
  ColumnLiteral,
  CompareOp,
  DecimalRules,
  ScarletFailure,
}

/**
 * Fixed-arity text functions, bound from one table.
 *
 * Each [[Call]] names its arguments, the kinds each accepts, and the order a refusal checks them.
 * A `DISTINCT` or `UNIQUE` call, or a wrong argument count, is unsupported. A `NULL` argument
 * makes the call a null of its result kind: text, boolean, or int. Otherwise the arguments are
 * bound left to right, a string literal as a UTF-8 literal, and the first refused argument in
 * [[Call.refusal]] order names its kind: `"<name> of <kind>"`, or `"<name> count of <kind>"` for a
 * count. Accepted kinds follow DuckDB, so they differ on purpose: `LEFT`, `RIGHT`, `REPEAT`, and
 * `SPLIT_PART` take an int or a bigint count, while `LPAD`, `RPAD`, and `CHR` take an int only.
 *
 * Semantics live in the kernels: `LEFT`/`RIGHT` count UTF-16 units and a negative count drops from
 * the other end; `REPEAT` of a non-positive count is empty; `CONTAINS`, `STARTS_WITH` (`PREFIX`),
 * and `ENDS_WITH` (`SUFFIX`) are case-sensitive with literal wildcards; `LPAD`/`RPAD` width is
 * code points; `REPLACE` is non-overlapping left to right; `TRANSLATE` maps code points; `ASCII`
 * is the first code point or 0; `CHR` refuses a surrogate or an out-of-range code point;
 * `SPLIT_PART` is 1-based and a negative index counts from the end.
 *
 * `GREATEST`, `LEAST`, `ABS`, and `CHAR_LENGTH` are bound separately below: the first two take two
 * or more arguments of one kind and ignore a null argument, `ABS` is a `0 - x` under a `x < 0`
 * case, and `CHAR_LENGTH` is `length`. Mixed numeric `GREATEST` or `LEAST` arms widen in
 * `widenPair`: int to long, a long beside a decimal to the maximum precision, and a decimal or int
 * beside a float to double. `FLOOR`, `CEIL`/`CEILING`, and `SIGN` are bound as `Floor`, `Ceil`,
 * and `Sign` nodes: rounding keeps a float or double kind and drops a decimal's scale, an int
 * rounds as a double, and `SIGN` is an int32, the closest kind to DuckDB's TINYINT. `MAKE_DATE`
 * and `LAST_DAY` are also bound separately: `MAKE_DATE` takes three int or long parts and
 * `LAST_DAY` a date or timestamp, each as a `MakeDate` or `LastDay` node. A null argument is a
 * null date, and a part triple that makes no calendar date refuses at run time.
 */
private[sql] object SqlTextCall:

  private final case class Arg(text: Boolean, accepts: Set[ColumnKind], noun: String)

  private val text = Arg(text = true, Set(ColumnKind.Utf8), "")
  private val anyCount = Arg(text = false, Set(ColumnKind.Int32, ColumnKind.Int64), " count")
  private val intCount = Arg(text = false, Set(ColumnKind.Int32), " count")
  private val codePoint = Arg(text = false, Set(ColumnKind.Int32), "")

  private enum Result:
    case Text, Bool, Int32

  /**
   * @param rawName
   *   when true a refusal names the function as written; otherwise in lower case.
   */
  private final case class Call(
      name: String,
      args: Vector[Arg],
      refusal: Vector[Int],
      result: Result,
      rawName: Boolean,
      build: Vector[Int] => ColumnExpr,
  )

  private def one(build: Int => ColumnExpr): Vector[Int] => ColumnExpr =
    case Vector(source) => build(source)
    case other => arity(other)

  private def two(build: (Int, Int) => ColumnExpr): Vector[Int] => ColumnExpr =
    case Vector(source, second) => build(source, second)
    case other => arity(other)

  private def three(build: (Int, Int, Int) => ColumnExpr): Vector[Int] => ColumnExpr =
    case Vector(source, second, third) => build(source, second, third)
    case other => arity(other)

  private def arity(ordinals: Vector[Int]): Nothing =
    throw new IllegalStateException(s"text call bound ${ordinals.length} arguments")

  /**
   * The call that `function` names. Each case builds its own, so that the first query does not
   * load every function.
   */
  private def callOf(function: Function): Option[Call] =
    val name = function.getName
    if name == null then None
    else
      val lower = name.toLowerCase(Locale.ROOT)
      lower match
        case "left" =>
          Some(
            Call(
              lower,
              Vector(text, anyCount),
              Vector(0, 1),
              Result.Text,
              rawName = true,
              two(ColumnExpr.Left.apply),
            ),
          )
        case "right" =>
          Some(
            Call(
              lower,
              Vector(text, anyCount),
              Vector(0, 1),
              Result.Text,
              rawName = true,
              two(ColumnExpr.Right.apply),
            ),
          )
        case "repeat" =>
          Some(
            Call(
              lower,
              Vector(text, anyCount),
              Vector(0, 1),
              Result.Text,
              rawName = false,
              two(ColumnExpr.Repeat.apply),
            ),
          )
        case "contains" =>
          Some(
            Call(
              lower,
              Vector(text, text),
              Vector(1, 0),
              Result.Bool,
              rawName = false,
              two(ColumnExpr.Contains.apply),
            ),
          )
        case "starts_with" | "prefix" =>
          Some(
            Call(
              lower,
              Vector(text, text),
              Vector(1, 0),
              Result.Bool,
              rawName = true,
              two(ColumnExpr.StartsWith.apply),
            ),
          )
        case "ends_with" | "suffix" =>
          Some(
            Call(
              lower,
              Vector(text, text),
              Vector(1, 0),
              Result.Bool,
              rawName = true,
              two(ColumnExpr.EndsWith.apply),
            ),
          )
        case "lpad" =>
          Some(
            Call(
              lower,
              Vector(text, intCount, text),
              Vector(2, 0, 1),
              Result.Text,
              rawName = true,
              three(ColumnExpr.Lpad.apply),
            ),
          )
        case "rpad" =>
          Some(
            Call(
              lower,
              Vector(text, intCount, text),
              Vector(2, 0, 1),
              Result.Text,
              rawName = true,
              three(ColumnExpr.Rpad.apply),
            ),
          )
        case "replace" =>
          Some(
            Call(
              lower,
              Vector(text, text, text),
              Vector(2, 1, 0),
              Result.Text,
              rawName = false,
              three(ColumnExpr.Replace.apply),
            ),
          )
        case "translate" =>
          Some(
            Call(
              lower,
              Vector(text, text, text),
              Vector(2, 1, 0),
              Result.Text,
              rawName = false,
              three(ColumnExpr.Translate.apply),
            ),
          )
        case "split_part" =>
          Some(
            Call(
              lower,
              Vector(text, text, anyCount),
              Vector(0, 1, 2),
              Result.Text,
              rawName = false,
              three(ColumnExpr.SplitPart.apply),
            ),
          )
        case "ascii" =>
          Some(
            Call(
              lower,
              Vector(text),
              Vector(0),
              Result.Int32,
              rawName = false,
              one(ColumnExpr.Ascii.apply),
            ),
          )
        case "chr" =>
          Some(
            Call(
              lower,
              Vector(codePoint),
              Vector(0),
              Result.Text,
              rawName = false,
              one(ColumnExpr.Chr.apply),
            ),
          )
        case _ => None

  def mentioned(function: Function): Boolean =
    callOf(function).isDefined || special(function)

  private def special(function: Function): Boolean =
    val name = function.getName
    SqlString.named(name, "greatest") || SqlString.named(name, "least") ||
    SqlString.named(name, "abs") || SqlString.named(name, "char_length") ||
    SqlString.named(name, "floor") || SqlString.named(name, "ceil") ||
    SqlString.named(name, "ceiling") || SqlString.named(name, "sign") ||
    SqlString.named(name, "make_date") || SqlString.named(name, "last_day") ||
    SqlString.named(name, "strftime")

  /** True for a listed call whose result is boolean, so a predicate can bind it directly. */
  def boolean(function: Function): Boolean = callOf(function).exists(_.result == Result.Bool)

  def bind(function: Function, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    if special(function) then
      SqlConvert.scalarFunction(function)
      val name = function.getName
      if SqlString.named(name, "abs") then absOf(function, frame)
      else if SqlString.named(name, "char_length") then charLengthOf(function, frame)
      else if SqlString.named(name, "floor") then roundingOf(function, frame, floor = true)
      else if SqlString.named(name, "ceil") || SqlString.named(name, "ceiling") then
        roundingOf(function, frame, floor = false)
      else if SqlString.named(name, "sign") then signOf(function, frame)
      else if SqlString.named(name, "make_date") then makeDateOf(function, frame)
      else if SqlString.named(name, "last_day") then lastDayOf(function, frame)
      else if SqlString.named(name, "strftime") then strftimeOf(function, frame)
      else extremeOf(function, frame, greater = SqlString.named(name, "greatest"))
    else
      callOf(function) match
        case Some(call) if !function.isDistinct && !function.isUnique =>
          val arguments = SqlConvert.arguments(function)
          if arguments.length != call.args.length then SqlConvert.unsupported(function)
          else if arguments.exists(SqlString.isNull) then nullOf(call.result, frame)
          else
            val (bound, ordinals) =
              arguments.zip(call.args).foldLeft((frame, Vector.empty[Int])) {
                case ((acc, placed), (expr, arg)) =>
                  val (next, at) =
                    if arg.text then SqlString.sideText(expr, acc) else SqlExpr.side(expr, acc)
                  (next, placed :+ at)
              }
            val placed = ordinals.zip(call.args)
            val refused = call.refusal.flatMap(placed.lift).find { case (at, arg) =>
              !arg.accepts.contains(SqlConvert.kindAt(bound, at))
            }
            refused match
              case Some((at, arg)) =>
                val label =
                  if call.rawName then function.getName
                  else call.name
                val kind = SqlConvert.kindAt(bound, at)
                throw ScarletFailure.unsupported(s"$label${arg.noun} of $kind is not supported")
              case None => bound.bind(call.build(ordinals))
        case _ => SqlConvert.unsupported(function)

  /** `GREATEST` and `LEAST` of two or more arguments, ignoring a null argument. */
  private def extremeOf(
      function: Function,
      frame: SqlConvert.Frame,
      greater: Boolean,
  ): (SqlConvert.Frame, Int) =
    val raw = SqlConvert.arguments(function)
    val args = raw.filterNot(SqlString.isNull)
    if raw.length < 2 || args.isEmpty then SqlConvert.unsupported(function)
    else
      val (bound, ordinals) =
        args.foldLeft((frame, Vector.empty[Int])) { case ((acc, placed), expr) =>
          val (next, at) = bindArg(expr, acc)
          (next, placed :+ at)
        }
      val kinds = ordinals.map(at => SqlConvert.kindAt(bound, at))
      if kinds.exists(kind => !extremeKind(kind)) then SqlConvert.unsupported(function)
      else
        ordinals
          .drop(1)
          .foldLeft((bound, ordinals.headOption.getOrElse(SqlConvert.unsupported(function)))) {
            case ((acc, left), right) => extremePair(acc, left, right, greater, function)
          }

  private def extremeKind(kind: ColumnKind): Boolean = kind match
    case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float32 | ColumnKind.Float64 |
        ColumnKind.Utf8 | ColumnKind.Decimal(_, _) | ColumnKind.Date | ColumnKind.Timestamp =>
      true
    case _ => false

  /** The better of two present-or-null arguments, null only when both are null. */
  private def extremePair(
      frame: SqlConvert.Frame,
      left: Int,
      right: Int,
      greater: Boolean,
      node: AnyRef,
  ): (SqlConvert.Frame, Int) =
    val (aligned, thenAt, elseAt) = SqlCase.align(frame, Some(left), Some(right))
    val leftAt = thenAt.getOrElse(SqlConvert.unsupported(node))
    val rightAt = elseAt.getOrElse(SqlConvert.unsupported(node))
    if SqlCase.sameKind(aligned, thenAt, aligned, elseAt) then
      pairOf(aligned, leftAt, rightAt, thenAt, elseAt, greater)
    else widenPair(aligned, leftAt, rightAt, greater, node)

  /**
   * A widening of one arm onto the other: int to long, a long beside a decimal to the maximum
   * precision, or a decimal or int beside a float to float64.
   */
  private def widenPair(
      frame: SqlConvert.Frame,
      left: Int,
      right: Int,
      greater: Boolean,
      node: AnyRef,
  ): (SqlConvert.Frame, Int) =
    (SqlConvert.kindAt(frame, left), SqlConvert.kindAt(frame, right)) match
      case (ColumnKind.Date, ColumnKind.Timestamp) =>
        val (next, widened) = frame.bind(ColumnExpr.Cast(left, ColumnKind.Timestamp))
        pairOf(next, widened, right, Some(widened), Some(right), greater)
      case (ColumnKind.Timestamp, ColumnKind.Date) =>
        val (next, widened) = frame.bind(ColumnExpr.Cast(right, ColumnKind.Timestamp))
        pairOf(next, left, widened, Some(left), Some(widened), greater)
      case (ColumnKind.Int32, ColumnKind.Int64) =>
        val (next, widened) = frame.bind(ColumnExpr.Cast(left, ColumnKind.Int64))
        pairOf(next, widened, right, Some(widened), Some(right), greater)
      case (ColumnKind.Int64, ColumnKind.Int32) =>
        val (next, widened) = frame.bind(ColumnExpr.Cast(right, ColumnKind.Int64))
        pairOf(next, left, widened, Some(left), Some(widened), greater)
      case (ColumnKind.Int64, ColumnKind.Decimal(precision, scale)) =>
        widenLongDecimal(frame, left, right, precision, scale, intFirst = true, greater)
      case (ColumnKind.Decimal(precision, scale), ColumnKind.Int64) =>
        widenLongDecimal(frame, right, left, precision, scale, intFirst = false, greater)
      case (ColumnKind.Float32, ColumnKind.Float64) =>
        val (next, widened) = frame.bind(ColumnExpr.Cast(left, ColumnKind.Float64))
        pairOf(next, widened, right, Some(widened), Some(right), greater)
      case (ColumnKind.Float64, ColumnKind.Float32) =>
        val (next, widened) = frame.bind(ColumnExpr.Cast(right, ColumnKind.Float64))
        pairOf(next, left, widened, Some(left), Some(widened), greater)
      case (
            ColumnKind.Decimal(_, _) | ColumnKind.Int32 | ColumnKind.Int64,
            ColumnKind.Float32 | ColumnKind.Float64,
          ) =>
        val (withLeft, leftAt) = toFloat64(frame, left)
        val (withRight, rightAt) = toFloat64(withLeft, right)
        pairOf(withRight, leftAt, rightAt, Some(leftAt), Some(rightAt), greater)
      case (
            ColumnKind.Float32 | ColumnKind.Float64,
            ColumnKind.Decimal(_, _) | ColumnKind.Int32 | ColumnKind.Int64,
          ) =>
        val (withLeft, leftAt) = toFloat64(frame, left)
        val (withRight, rightAt) = toFloat64(withLeft, right)
        pairOf(withRight, leftAt, rightAt, Some(leftAt), Some(rightAt), greater)
      case _ => SqlConvert.unsupported(node)

  /** A long beside a decimal becomes the maximum-precision decimal at the decimal's scale. */
  private def widenLongDecimal(
      frame: SqlConvert.Frame,
      intOrd: Int,
      decimalOrd: Int,
      precision: Int,
      scale: Int,
      intFirst: Boolean,
      greater: Boolean,
  ): (SqlConvert.Frame, Int) =
    val target = ColumnKind.Decimal(DecimalRules.MaxPrecision, scale)
    val (casted, cast) = frame.bind(ColumnExpr.Cast(intOrd, target))
    val (done, widened) =
      if DecimalRules.MaxPrecision > precision then
        widenDecimal(casted, decimalOrd, DecimalRules.MaxPrecision - precision)
      else (casted, decimalOrd)
    if intFirst then pairOf(done, cast, widened, Some(cast), Some(widened), greater)
    else pairOf(done, widened, cast, Some(widened), Some(cast), greater)

  /** One multiply by 1 raises a decimal's precision by `gap`, keeping its value and scale. */
  private def widenDecimal(
      frame: SqlConvert.Frame,
      ordinal: Int,
      gap: Int,
  ): (SqlConvert.Frame, Int) =
    val (withOne, one) = frame.bind(ColumnExpr.Lit(ColumnLiteral.Decimal(gap, 0, 1L)))
    withOne.bind(ColumnExpr.Mul(ordinal, one))

  /** An ordinal already a double stays; every other numeric kind casts to double. */
  private def toFloat64(frame: SqlConvert.Frame, ordinal: Int): (SqlConvert.Frame, Int) =
    if SqlConvert.kindAt(frame, ordinal) == ColumnKind.Float64 then (frame, ordinal)
    else frame.bind(ColumnExpr.Cast(ordinal, ColumnKind.Float64))

  private def pairOf(
      frame: SqlConvert.Frame,
      leftAt: Int,
      rightAt: Int,
      thenAt: Option[Int],
      elseAt: Option[Int],
      greater: Boolean,
  ): (SqlConvert.Frame, Int) =
    val op = if greater then CompareOp.Ge else CompareOp.Le
    val (leftNullFrame, leftNull) = frame.bind(ColumnExpr.IsNull(leftAt))
    val (leftPresentFrame, leftPresent) = leftNullFrame.bind(ColumnExpr.Not(leftNull))
    val (rightNullFrame, rightNull) = leftPresentFrame.bind(ColumnExpr.IsNull(rightAt))
    val (compared, flag) = rightNullFrame.bind(ColumnExpr.Compare(op, leftAt, rightAt))
    val (guarded, guard) = compared.bind(ColumnExpr.Or(rightNull, flag))
    val (checked, cond) = guarded.bind(ColumnExpr.And(leftPresent, guard))
    checked.bind(ColumnExpr.Case(cond, thenAt, elseAt))

  /** A string literal binds as text. Every other argument uses [[SqlExpr.side]]. */
  private def bindArg(expr: Expression, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    SqlConvert.unwrap(expr) match
      case value: StringValue => SqlCase.bindText(value, frame)
      case other => SqlExpr.side(other, frame)
  private def nullOf(result: Result, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    val kind = result match
      case Result.Text => ColumnKind.Utf8
      case Result.Bool => ColumnKind.Bool
      case Result.Int32 => ColumnKind.Int32
    SqlParams.nullColumn(kind, frame)

  /**
   * `FLOOR` and `CEIL`/`CEILING` of one numeric argument, as a `Floor` or `Ceil` node. An int or a
   * long becomes a double and a decimal drops its scale, as in DuckDB. A null literal is a null
   * double; every other kind is refused by name.
   */
  private def roundingOf(
      function: Function,
      frame: SqlConvert.Frame,
      floor: Boolean,
  ): (SqlConvert.Frame, Int) =
    SqlConvert.arguments(function) match
      case List(only) if SqlString.isNull(only) =>
        SqlParams.nullColumn(ColumnKind.Float64, frame)
      case List(only) =>
        val (placed, ordinal) = SqlExpr.side(only, frame)
        val label = if (floor) then "floor" else "ceil"
        SqlConvert.kindAt(placed, ordinal) match
          case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float32 | ColumnKind.Float64 |
              ColumnKind.Decimal(_, _) =>
            if (floor) then placed.bind(ColumnExpr.Floor(ordinal))
            else placed.bind(ColumnExpr.Ceil(ordinal))
          case other => throw ScarletFailure.unsupported(s"$label of $other is not supported")
      case _ => SqlConvert.unsupported(function)

  /**
   * `SIGN` of one numeric argument, as a `Sign` node: -1, 0, or 1 as an int32, the closest Scarlet
   * kind to DuckDB's TINYINT. A null literal is a null int32; every other kind is refused by name.
   */
  private def signOf(function: Function, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    SqlConvert.arguments(function) match
      case List(only) if SqlString.isNull(only) =>
        SqlParams.nullColumn(ColumnKind.Int32, frame)
      case List(only) =>
        val (placed, ordinal) = SqlExpr.side(only, frame)
        SqlConvert.kindAt(placed, ordinal) match
          case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float32 | ColumnKind.Float64 |
              ColumnKind.Decimal(_, _) =>
            placed.bind(ColumnExpr.Sign(ordinal))
          case other => throw ScarletFailure.unsupported(s"sign of $other is not supported")
      case _ => SqlConvert.unsupported(function)

  /**
   * `MAKE_DATE` of three int or long parts, as a `MakeDate` node. A null literal part is a null
   * date; every other kind is refused by name.
   */
  private def makeDateOf(function: Function, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    SqlConvert.arguments(function) match
      case parts if parts.length == 3 && parts.exists(SqlString.isNull) =>
        SqlParams.nullColumn(ColumnKind.Date, frame)
      case parts if parts.length == 3 =>
        val (placed, ordinals) =
          parts.foldLeft((frame, Vector.empty[Int])) { case ((acc, held), expr) =>
            val (next, at) = SqlExpr.side(expr, acc)
            (next, held :+ at)
          }
        val bad = ordinals.find(at => !integerKind(SqlConvert.kindAt(placed, at)))
        bad match
          case Some(at) =>
            throw ScarletFailure.unsupported(
              s"make_date of ${SqlConvert.kindAt(placed, at)} is not supported",
            )
          case None =>
            ordinals match
              case Vector(year, month, day) => placed.bind(ColumnExpr.MakeDate(year, month, day))
              case _ => SqlConvert.unsupported(function)
      case _ => SqlConvert.unsupported(function)

  /** `LAST_DAY` of a date or timestamp, as a `LastDay` node. A null literal is a null date. */
  private def lastDayOf(function: Function, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    SqlConvert.arguments(function) match
      case List(only) if SqlString.isNull(only) =>
        SqlParams.nullColumn(ColumnKind.Date, frame)
      case List(only) =>
        val (placed, ordinal) = SqlExpr.side(only, frame)
        SqlConvert.kindAt(placed, ordinal) match
          case ColumnKind.Date | ColumnKind.Timestamp => placed.bind(ColumnExpr.LastDay(ordinal))
          case other => throw ScarletFailure.unsupported(s"last_day of $other is not supported")
      case _ => SqlConvert.unsupported(function)

  /**
   * `STRFTIME(d, fmt)`: a date or timestamp and a literal format, as a `Concat` chain of
   * zero-padded date parts. `%Y %m %d %H %M %S %j %%` only; any other specifier, a trailing `%`,
   * an empty format, or a non-literal format stays refused. A null date stays null.
   */
  private def strftimeOf(function: Function, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    SqlConvert.arguments(function) match
      case List(sourceExpr, formatExpr) =>
        formatOf(formatExpr) match
          case Some(format) =>
            val (placed, ordinal) = SqlExpr.side(sourceExpr, frame)
            SqlConvert.kindAt(placed, ordinal) match
              case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Date | ColumnKind.Timestamp =>
                buildFormat(
                  placed,
                  ordinal,
                  SqlConvert.kindAt(placed, ordinal),
                  format,
                  0,
                  None,
                ) match
                  case (finalFrame, Some(result)) =>
                    if format.replace("%%", "").contains("%") then (finalFrame, result)
                    else
                      // A constant format still yields null for a null date.
                      val (checked, isNull) = finalFrame.bind(ColumnExpr.IsNull(ordinal))
                      checked.bind(ColumnExpr.Case(isNull, None, Some(result)))
                  case _ => SqlConvert.unsupported(function)
              case other =>
                throw ScarletFailure.unsupported(s"${function.getName} of $other is not supported")
          case None => SqlConvert.unsupported(formatExpr)
      case _ => SqlConvert.unsupported(function)

  private def formatOf(expr: Expression): Option[String] =
    SqlConvert.unwrap(expr) match
      case value: StringValue =>
        val format = value.getValue
        if format == null || format.isEmpty then None
        else if validFormat(format) then Some(format)
        else
          throw ScarletFailure.unsupported(
            s"strftime format $format is not supported",
          )
      case _ => None

  private def validFormat(format: String, at: Int = 0): Boolean =
    if at >= format.length then true
    else if format.charAt(at) != '%' then validFormat(format, at + 1)
    else if at + 1 >= format.length then false
    else
      format.charAt(at + 1) match
        case 'Y' | 'm' | 'd' | 'H' | 'M' | 'S' | 'j' | '%' => validFormat(format, at + 2)
        case _ => false

  private def buildFormat(
      frame: SqlConvert.Frame,
      source: Int,
      kind: ColumnKind,
      format: String,
      at: Int,
      acc: Option[Int],
  ): (SqlConvert.Frame, Option[Int]) =
    if at >= format.length then (frame, acc)
    else if format.charAt(at) == '%' then
      val spec = format.charAt(at + 1)
      val (pieceFrame, piece) =
        if spec == '%' then frame.bind(ColumnExpr.Lit(ColumnLiteral.Utf8("%")))
        else paddedPart(frame, source, kind, spec)
      joinPiece(pieceFrame, acc, piece, format, source, kind, at + 2)
    else
      val found = format.indexOf('%', at)
      val end = if found < 0 then format.length else found
      val (pieceFrame, piece) =
        frame.bind(ColumnExpr.Lit(ColumnLiteral.Utf8(format.substring(at, end))))
      joinPiece(pieceFrame, acc, piece, format, source, kind, end)

  private def joinPiece(
      frame: SqlConvert.Frame,
      acc: Option[Int],
      piece: Int,
      format: String,
      source: Int,
      kind: ColumnKind,
      next: Int,
  ): (SqlConvert.Frame, Option[Int]) =
    acc match
      case Some(held) =>
        val (joined, result) = frame.bind(ColumnExpr.Concat(held, piece, skipNull = false))
        buildFormat(joined, source, kind, format, next, Some(result))
      case None => buildFormat(frame, source, kind, format, next, Some(piece))

  private def paddedPart(
      frame: SqlConvert.Frame,
      source: Int,
      kind: ColumnKind,
      spec: Char,
  ): (SqlConvert.Frame, Int) =
    val (partFrame, part) = spec match
      case 'Y' => frame.bind(ColumnExpr.Year(source))
      case 'm' => frame.bind(ColumnExpr.Month(source))
      case 'd' => frame.bind(ColumnExpr.Day(source))
      case 'H' => frame.bind(ColumnExpr.Hour(source))
      case 'M' if kind == ColumnKind.Int32 => minuteZero(frame, source)
      case 'M' => frame.bind(ColumnExpr.Minute(source))
      case 'S' => frame.bind(ColumnExpr.Second(source))
      case 'j' => frame.bind(ColumnExpr.Doy(source))
      case _ => SqlConvert.unsupported(spec.toString)
    val (castFrame, text) = partFrame.bind(ColumnExpr.Cast(part, ColumnKind.Utf8))
    val (widthFrame, width) = castFrame.bind(ColumnExpr.Lit(ColumnLiteral.Int32(widthOf(spec))))
    val (padFrame, pad) = widthFrame.bind(ColumnExpr.Lit(ColumnLiteral.Utf8("0")))
    padFrame.bind(ColumnExpr.Lpad(text, width, pad))

  /** A day count is midnight: minute 0, null only when the day count is null. */
  private def minuteZero(frame: SqlConvert.Frame, source: Int): (SqlConvert.Frame, Int) =
    val (checked, isNull) = frame.bind(ColumnExpr.IsNull(source))
    val (withZero, zero) = checked.bind(ColumnExpr.Lit(ColumnLiteral.Int32(0)))
    withZero.bind(ColumnExpr.Case(isNull, None, Some(zero)))

  private def widthOf(spec: Char): Int =
    spec match
      case 'Y' => 4
      case 'j' => 3
      case _ => 2

  private def integerKind(kind: ColumnKind): Boolean =
    kind == ColumnKind.Int32 || kind == ColumnKind.Int64

  private def charLengthOf(function: Function, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    SqlConvert.arguments(function) match
      case List(only) =>
        val (placed, ordinal) = SqlString.sideText(only, frame)
        SqlString.requireUtf8(placed, ordinal, "char_length")
        placed.bind(ColumnExpr.Len(ordinal))
      case _ => SqlConvert.unsupported(function)

  private def absOf(function: Function, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    SqlConvert.arguments(function) match
      case List(only) =>
        val (placed, ordinal) = SqlExpr.side(only, frame)
        SqlConvert.kindAt(placed, ordinal) match
          case ColumnKind.Decimal(precision, scale) =>
            val (zeroed, zero) = placed.bind(ColumnExpr.Lit(SqlExpr.intLiteral(0L)))
            val (negated, flipped) = zeroed.bind(ColumnExpr.Sub(zero, ordinal))
            SqlConvert.kindAt(negated, flipped) match
              case ColumnKind.Decimal(flippedPrecision, _) if flippedPrecision > precision =>
                val (withOne, one) =
                  negated.bind(
                    ColumnExpr.Lit(ColumnLiteral.Decimal(flippedPrecision - precision, 0, 1L)),
                  )
                val (widened, widenedAt) = withOne.bind(ColumnExpr.Mul(ordinal, one))
                val (flagged, negative) =
                  widened.bind(ColumnExpr.Compare(CompareOp.Lt, ordinal, zero))
                flagged.bind(ColumnExpr.Case(negative, Some(flipped), Some(widenedAt)))
              case _ => SqlConvert.unsupported(function)
          case kind @ (ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float32 |
              ColumnKind.Float64) =>
            val (zeroed, zero) = placed.bind(ColumnExpr.Lit(SqlExpr.intLiteral(0L)))
            val (negated, flipped) = zeroed.bind(ColumnExpr.Sub(zero, ordinal))
            val (restored, flippedAt) =
              if SqlConvert.kindAt(negated, flipped) == kind then (negated, flipped)
              else negated.bind(ColumnExpr.Cast(flipped, kind))
            val (flagged, negative) =
              restored.bind(ColumnExpr.Compare(CompareOp.Lt, ordinal, zero))
            flagged.bind(ColumnExpr.Case(negative, Some(flippedAt), Some(ordinal)))
          case other => throw ScarletFailure.unsupported(s"abs of $other is not supported")
      case _ => SqlConvert.unsupported(function)
