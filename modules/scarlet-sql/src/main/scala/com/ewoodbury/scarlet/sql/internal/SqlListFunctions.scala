package com.ewoodbury.scarlet.sql.internal

import java.util.Locale

import net.sf.jsqlparser.expression.*
import net.sf.jsqlparser.expression.operators.arithmetic.Concat as Pipe

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

/**
 * The list building functions: `list_concat` and `||`, `list_append` / `list_prepend`, `flatten`,
 * `list_resize`, `list_reverse`, and `repeat` for lists.
 *
 * A null list stays null. `list_concat` skips null arguments, but `||` of two lists does not.
 * Element kinds unify as list literals do, widening numeric kinds; a mixed family refuses by name.
 * A null element is a value, not a null list.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[sql] object SqlListFunctions:

  private val names =
    Set(
      "list_concat",
      "list_append",
      "array_append",
      "array_push_back",
      "list_prepend",
      "array_prepend",
      "flatten",
      "list_resize",
      "list_reverse",
      "array_reverse",
      "repeat",
    )

  def mentioned(function: Function): Boolean =
    function.getName != null && names(lower(function.getName))

  def bind(function: Function, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    SqlConvert.scalarFunction(function)
    if !mentioned(function) then SqlConvert.unsupported(function)
    val name = lower(function.getName)
    name match
      case "list_concat" => concat(SqlConvert.arguments(function), frame, name)
      case "list_append" | "array_append" | "array_push_back" =>
        append(SqlConvert.arguments(function), frame, name, front = false)
      case "list_prepend" | "array_prepend" =>
        append(SqlConvert.arguments(function), frame, name, front = true)
      case "flatten" => flatten(SqlConvert.arguments(function), frame, name)
      case "list_resize" => resize(SqlConvert.arguments(function), frame, name)
      case "list_reverse" | "array_reverse" => reverse(SqlConvert.arguments(function), frame, name)
      case "repeat" => repeat(function, frame, name)
      case _ => SqlConvert.unsupported(function)

  /** `||` of two lists, or text when neither side is a list. A mixed pair refuses by name. */
  def bindPipe(pipe: Pipe, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    if SqlParams.isNull(pipe.getLeftExpression) || SqlParams.isNull(pipe.getRightExpression)
    then SqlString.bindPipe(pipe, frame)
    else
      val (leftFrame, left) = SqlExpr.side(pipe.getLeftExpression, frame)
      val leftKind = SqlConvert.kindAt(leftFrame, left)
      val (ready, right) = SqlExpr.side(pipe.getRightExpression, leftFrame)
      val rightKind = SqlConvert.kindAt(ready, right)
      (leftKind, rightKind) match
        case (_: ColumnKind.List, _: ColumnKind.List) =>
          pipeLists(ready, left, right, "||", skipNull = false)
        case (_: ColumnKind.List, _) | (_, _: ColumnKind.List) =>
          throw ScarletFailure.unsupported(
            s"|| of ${leftKind.label} and ${rightKind.label} is not supported",
          )
        case _ => SqlString.bindPipe(pipe, frame)

  private def concat(
      args: List[Expression],
      frame: SqlConvert.Frame,
      name: String,
  ): (SqlConvert.Frame, Int) =
    if args.isEmpty then throw ScarletFailure.unsupported(s"$name takes at least one argument")
    var placed = frame
    var sides = Vector.empty[(Int, ColumnKind)]
    args.foreach { arg =>
      if !SqlParams.isNull(arg) then
        val (next, ordinal) = SqlExpr.side(arg, placed)
        placed = next
        sides = sides :+ (ordinal, SqlConvert.kindAt(next, ordinal))
    }
    if sides.isEmpty then
      val (done, nullList) = SqlParams.nullColumn(ColumnKind.List(ColumnKind.Int32), placed)
      (done, nullList)
    else
      val kinds = sides.map { case (_, kind) =>
        kind match
          case list: ColumnKind.List => list
          case other => notFor(name, other)
      }
      val target: ColumnKind.List = ColumnKind.List(unifyAll(kinds.map(_.element), name))
      // A null argument is skipped by the kernel, so it needs no ordinal at all.
      val (done, ordinals) = sides.foldLeft((placed, Vector.empty[Int])) {
        case ((current, acc), (ordinal, _)) =>
          val (next, cast) = castOrdinal(current, ordinal, target)
          (next, acc :+ cast)
      }
      done.bind(ColumnExpr.ListConcat(target, ordinals, skipNull = true))

  private def pipeLists(
      frame: SqlConvert.Frame,
      left: Int,
      right: Int,
      name: String,
      skipNull: Boolean,
  ): (SqlConvert.Frame, Int) =
    val leftKind = SqlConvert.kindAt(frame, left) match
      case list: ColumnKind.List => list
      case other => notFor(name, other)
    val rightKind = SqlConvert.kindAt(frame, right) match
      case list: ColumnKind.List => list
      case other => notFor(name, other)
    val unified = unify(leftKind.element, rightKind.element, name)
    val target: ColumnKind.List = ColumnKind.List(unified)
    val (placed, castLeft) = castOrdinal(frame, left, target)
    val (done, castRight) = castOrdinal(placed, right, target)
    done.bind(ColumnExpr.ListConcat(target, Vector(castLeft, castRight), skipNull))

  private def append(
      args: List[Expression],
      frame: SqlConvert.Frame,
      name: String,
      front: Boolean,
  ): (SqlConvert.Frame, Int) =
    val (listExpr, valueExpr) = args match
      case List(first, second) if front => (second, first)
      case List(first, second) => (first, second)
      case _ => SqlConvert.unsupported(name)
    if SqlParams.isNull(listExpr) then
      val (placed, value) =
        if SqlParams.isNull(valueExpr) then
          val (withSample, sample) = SqlParams.nullColumn(ColumnKind.Int32, frame)
          (withSample, sample)
        else SqlExpr.side(valueExpr, frame)
      val valueKind = SqlConvert.kindAt(placed, value)
      val (done, nullList) = SqlParams.nullColumn(ColumnKind.List(valueKind), placed)
      done.bind(ColumnExpr.ListAppend(ColumnKind.List(valueKind), nullList, value, front))
    else
      val (placed, list) = SqlExpr.side(listExpr, frame)
      val listKind = SqlConvert.kindAt(placed, list) match
        case list: ColumnKind.List => list
        case other => notFor(name, other)
      val (ready, value) =
        if SqlParams.isNull(valueExpr) then SqlParams.nullColumn(listKind.element, placed)
        else SqlExpr.side(valueExpr, placed)
      val unified = unify(listKind.element, SqlConvert.kindAt(ready, value), name)
      val target: ColumnKind.List = ColumnKind.List(unified)
      val (casted, castList) = castOrdinal(ready, list, target)
      val (done, castValue) = castOrdinal(casted, value, unified)
      done.bind(ColumnExpr.ListAppend(target, castList, castValue, front))

  private def flatten(
      args: List[Expression],
      frame: SqlConvert.Frame,
      name: String,
  ): (SqlConvert.Frame, Int) =
    args match
      case List(arg) if SqlParams.isNull(arg) =>
        SqlParams.nullColumn(ColumnKind.List(ColumnKind.List(ColumnKind.Int32)), frame)
      case List(array: ArrayConstructor)
          if array.getExpressions == null || array.getExpressions.isEmpty =>
        frame.bind(ColumnExpr.ListLit(ColumnKind.List(ColumnKind.Int32), Vector.empty))
      case List(arg) =>
        val (placed, ordinal) = SqlExpr.side(arg, frame)
        SqlConvert.kindAt(placed, ordinal) match
          case ColumnKind.List(inner: ColumnKind.List) =>
            placed.bind(ColumnExpr.ListFlatten(inner, ordinal))
          case ColumnKind.List(other) =>
            throw ScarletFailure.unsupported(s"$name of List($other) is not supported")
          case other => notFor(name, other)
      case _ => SqlConvert.unsupported(name)

  private def resize(
      args: List[Expression],
      frame: SqlConvert.Frame,
      name: String,
  ): (SqlConvert.Frame, Int) =
    (args match
      case List(listExpr, countExpr) => (listExpr, countExpr, None)
      case List(listExpr, countExpr, fillExpr) => (listExpr, countExpr, Some(fillExpr))
      case _ => SqlConvert.unsupported(name)
    ) match
      case (listExpr, countExpr, fillExpr) =>
        val (placed, count) =
          if SqlParams.isNull(countExpr) then SqlParams.nullColumn(ColumnKind.Int32, frame)
          else SqlExpr.side(countExpr, frame)
        SqlConvert.kindAt(placed, count) match
          case ColumnKind.Int32 | ColumnKind.Int64 => ()
          case other => notFor(name, other)
        if SqlParams.isNull(listExpr) then
          val elementKind = fillExpr match
            case Some(fill) =>
              val (filled, fillOrdinal) = SqlExpr.side(fill, placed)
              SqlConvert.kindAt(filled, fillOrdinal)
            case None => ColumnKind.Int32
          val (done, nullList) =
            SqlParams.nullColumn(ColumnKind.List(elementKind), placed)
          done.bind(ColumnExpr.ListResize(ColumnKind.List(elementKind), nullList, count, None))
        else
          val (ready, list) = SqlExpr.side(listExpr, placed)
          val listKind = SqlConvert.kindAt(ready, list) match
            case list: ColumnKind.List => list
            case other => notFor(name, other)
          fillExpr match
            case None => ready.bind(ColumnExpr.ListResize(listKind, list, count, None))
            case Some(fill) =>
              val (filled, fillOrdinal) = SqlExpr.side(fill, ready)
              val unified = unify(listKind.element, SqlConvert.kindAt(filled, fillOrdinal), name)
              val target: ColumnKind.List = ColumnKind.List(unified)
              val (casted, castList) = castOrdinal(filled, list, target)
              val (done, castFill) = castOrdinal(casted, fillOrdinal, unified)
              done.bind(ColumnExpr.ListResize(target, castList, count, Some(castFill)))

  private def reverse(
      args: List[Expression],
      frame: SqlConvert.Frame,
      name: String,
  ): (SqlConvert.Frame, Int) =
    args match
      case List(arg) =>
        val (placed, ordinal) = SqlExpr.side(arg, frame)
        SqlConvert.kindAt(placed, ordinal) match
          case list: ColumnKind.List => placed.bind(ColumnExpr.ListReverse(list, ordinal))
          case other => notFor(name, other)
      case _ => SqlConvert.unsupported(name)

  private def repeat(
      function: Function,
      frame: SqlConvert.Frame,
      name: String,
  ): (SqlConvert.Frame, Int) =
    SqlConvert.arguments(function) match
      case List(listExpr, _) if SqlParams.isNull(listExpr) =>
        SqlParams.nullColumn(ColumnKind.List(ColumnKind.Int32), frame)
      case List(listExpr, countExpr) =>
        val (placed, list) = SqlExpr.side(listExpr, frame)
        SqlConvert.kindAt(placed, list) match
          case listKind: ColumnKind.List =>
            val (ready, count) =
              if SqlParams.isNull(countExpr) then SqlParams.nullColumn(ColumnKind.Int32, placed)
              else SqlExpr.side(countExpr, placed)
            SqlConvert.kindAt(ready, count) match
              case ColumnKind.Int32 | ColumnKind.Int64 =>
                ready.bind(ColumnExpr.ListRepeat(listKind, list, count))
              case other => notFor(name, other)
          case _ => SqlTextCall.bind(function, frame)
      case _ => SqlTextCall.bind(function, frame)

  private def unifyAll(kinds: Vector[ColumnKind], name: String): ColumnKind =
    kinds
      .foldLeft(Option.empty[ColumnKind]) { (acc, kind) =>
        acc.map(unify(_, kind, name)).orElse(Some(kind))
      }
      .getOrElse(ColumnKind.Int32)

  private def unify(left: ColumnKind, right: ColumnKind, name: String): ColumnKind =
    if left == right then left
    else
      val found = (left, right) match
        case (ColumnKind.Int32, ColumnKind.Int64) | (ColumnKind.Int64, ColumnKind.Int32) =>
          Some(ColumnKind.Int64)
        case (ColumnKind.Float64, other) if numeric(other) => Some(ColumnKind.Float64)
        case (other, ColumnKind.Float64) if numeric(other) => Some(ColumnKind.Float64)
        case (ColumnKind.Float32, other) if numeric(other) => Some(ColumnKind.Float32)
        case (other, ColumnKind.Float32) if numeric(other) => Some(ColumnKind.Float32)
        case (a, b) if decimalPart(a).isDefined && decimalPart(b).isDefined =>
          unifyDecimal(decimalPart(a).get, decimalPart(b).get)
        case _ => None
      found.getOrElse(
        throw ScarletFailure.unsupported(s"$name of $left and $right is not supported"),
      )

  private def numeric(kind: ColumnKind): Boolean = decimalPart(kind).isDefined ||
    (kind match
      case ColumnKind.Float32 | ColumnKind.Float64 => true
      case _ => false)

  private def decimalPart(kind: ColumnKind): Option[(Int, Int)] = kind match
    case ColumnKind.Int32 => Some((DecimalRules.Int32Precision, 0))
    case ColumnKind.Int64 => Some((DecimalRules.MaxPrecision + 1, 0))
    case ColumnKind.Decimal(precision, scale) => Some((precision, scale))
    case _ => None

  private def unifyDecimal(left: (Int, Int), right: (Int, Int)): Option[ColumnKind] =
    val (leftPrecision, leftScale) = left
    val (rightPrecision, rightScale) = right
    val scale = math.max(leftScale, rightScale)
    val whole = math.max(leftPrecision - leftScale, rightPrecision - rightScale)
    val raw = whole + scale
    if raw > Decimal38.MaxPrecision || scale > Decimal38.MaxPrecision then None
    else
      val precision = math.min(DecimalRules.MaxPrecision, raw)
      if precision < scale then None else Some(ColumnKind.Decimal(precision, scale))

  private def castOrdinal(
      frame: SqlConvert.Frame,
      ordinal: Int,
      target: ColumnKind,
  ): (SqlConvert.Frame, Int) =
    val from = SqlConvert.kindAt(frame, ordinal)
    if from == target then (frame, ordinal)
    else
      (from, target) match
        case (from: ColumnKind.Decimal, to: ColumnKind.Decimal) =>
          SqlDecimal.resize(frame, ordinal, from, to)
        case (list: ColumnKind.List, targetList: ColumnKind.List)
            if list.element != targetList.element =>
          (list.element, targetList.element) match
            case (from: ColumnKind.Decimal, _: ColumnKind.Decimal) =>
              val (wide, at) = frame.bind(
                ColumnExpr.Cast(
                  ordinal,
                  ColumnKind.List(ColumnKind.Decimal(Decimal38.MaxPrecision, from.scale)),
                ),
              )
              wide.bind(ColumnExpr.Cast(at, targetList))
            case _ => frame.bind(ColumnExpr.Cast(ordinal, target))
        case _ => frame.bind(ColumnExpr.Cast(ordinal, target))

  private def notFor(name: String, kind: ColumnKind): Nothing =
    throw ScarletFailure.unsupported(s"$name of ${kind.label} is not supported")

  private def lower(name: String): String = name.toLowerCase(Locale.ROOT)
