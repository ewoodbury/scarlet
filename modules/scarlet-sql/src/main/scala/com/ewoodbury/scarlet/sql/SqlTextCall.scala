package com.ewoodbury.scarlet.sql

import net.sf.jsqlparser.expression.Function

import com.ewoodbury.scarlet.core.*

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
   *   when true a refusal names the function as written; otherwise it uses the first name.
   */
  private final case class Call(
      names: Vector[String],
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

  private val calls: Vector[Call] = Vector(
    Call(
      Vector("left"),
      Vector(text, anyCount),
      Vector(0, 1),
      Result.Text,
      rawName = true,
      two(ColumnExpr.Left.apply),
    ),
    Call(
      Vector("right"),
      Vector(text, anyCount),
      Vector(0, 1),
      Result.Text,
      rawName = true,
      two(ColumnExpr.Right.apply),
    ),
    Call(
      Vector("repeat"),
      Vector(text, anyCount),
      Vector(0, 1),
      Result.Text,
      rawName = false,
      two(ColumnExpr.Repeat.apply),
    ),
    Call(
      Vector("contains"),
      Vector(text, text),
      Vector(1, 0),
      Result.Bool,
      rawName = false,
      two(ColumnExpr.Contains.apply),
    ),
    Call(
      Vector("starts_with", "prefix"),
      Vector(text, text),
      Vector(1, 0),
      Result.Bool,
      rawName = true,
      two(ColumnExpr.StartsWith.apply),
    ),
    Call(
      Vector("ends_with", "suffix"),
      Vector(text, text),
      Vector(1, 0),
      Result.Bool,
      rawName = true,
      two(ColumnExpr.EndsWith.apply),
    ),
    Call(
      Vector("lpad"),
      Vector(text, intCount, text),
      Vector(2, 0, 1),
      Result.Text,
      rawName = true,
      three(ColumnExpr.Lpad.apply),
    ),
    Call(
      Vector("rpad"),
      Vector(text, intCount, text),
      Vector(2, 0, 1),
      Result.Text,
      rawName = true,
      three(ColumnExpr.Rpad.apply),
    ),
    Call(
      Vector("replace"),
      Vector(text, text, text),
      Vector(2, 1, 0),
      Result.Text,
      rawName = false,
      three(ColumnExpr.Replace.apply),
    ),
    Call(
      Vector("translate"),
      Vector(text, text, text),
      Vector(2, 1, 0),
      Result.Text,
      rawName = false,
      three(ColumnExpr.Translate.apply),
    ),
    Call(
      Vector("split_part"),
      Vector(text, text, anyCount),
      Vector(0, 1, 2),
      Result.Text,
      rawName = false,
      three(ColumnExpr.SplitPart.apply),
    ),
    Call(
      Vector("ascii"),
      Vector(text),
      Vector(0),
      Result.Int32,
      rawName = false,
      one(ColumnExpr.Ascii.apply),
    ),
    Call(
      Vector("chr"),
      Vector(codePoint),
      Vector(0),
      Result.Text,
      rawName = false,
      one(ColumnExpr.Chr.apply),
    ),
  )

  private def callOf(function: Function): Option[Call] =
    Option(function.getName).flatMap(present =>
      calls.find(_.names.exists(SqlString.named(present, _))),
    )

  def mentioned(function: Function): Boolean = callOf(function).isDefined

  /** True for a listed call whose result is boolean, so a predicate can bind it directly. */
  def boolean(function: Function): Boolean = callOf(function).exists(call =>
    call.result match
      case Result.Bool => true
      case _ => false,
  )

  def bind(function: Function, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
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
                else call.names.headOption.getOrElse(function.getName)
              val kind = SqlConvert.kindAt(bound, at)
              throw new IllegalArgumentException(s"$label${arg.noun} of $kind is not supported")
            case None => bound.bind(call.build(ordinals))
      case _ => SqlConvert.unsupported(function)

  private def nullOf(result: Result, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    result match
      case Result.Text => SqlString.nullText(frame)
      case Result.Bool => fallback(frame, ColumnLiteral.Bool(false))
      case Result.Int32 => fallback(frame, ColumnLiteral.Int32(0))

  /** A null of `default`'s kind: a case with a true flag, no arm, and `default` as else. */
  private def fallback(frame: SqlConvert.Frame, default: ColumnLiteral): (SqlConvert.Frame, Int) =
    val (flagFrame, flag) = frame.bind(ColumnExpr.Lit(ColumnLiteral.Bool(true)))
    val (valueFrame, value) = flagFrame.bind(ColumnExpr.Lit(default))
    valueFrame.bind(ColumnExpr.Case(flag, None, Some(value)))
