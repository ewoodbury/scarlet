package com.ewoodbury.scarlet.sql.internal

import java.util.Locale

import net.sf.jsqlparser.expression.*

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

/**
 * The list search functions: `list_position` / `list_indexof`, `list_has_any`, `list_has_all`, and
 * `list_intersect`.
 *
 * A null needle in `list_position` matches the first null element. Null elements never match a
 * non-null needle, and null elements in the second list of `list_has_all` are satisfied. A null
 * list is null, except that `list_intersect` of a non-null list with a null list is empty.
 */
private[sql] object SqlListSearch:

  private val names =
    Set("list_position", "list_indexof", "list_has_any", "list_has_all", "list_intersect")

  def mentioned(function: Function): Boolean =
    function.getName != null && names(lower(function.getName))

  /** The two list functions that return a boolean, for use as a bare condition. */
  def boolean(function: Function): Boolean =
    function.getName != null &&
      (lower(function.getName) == "list_has_any" || lower(function.getName) == "list_has_all")

  def bind(function: Function, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    SqlConvert.scalarFunction(function)
    if !mentioned(function) then SqlConvert.unsupported(function)
    val name = lower(function.getName)
    SqlConvert.arguments(function) match
      case List(list, value) if name == "list_position" || name == "list_indexof" =>
        val (placed, at) = SqlExpr.side(list, frame)
        val kind = SqlConvert.kindAt(placed, at) match
          case listKind @ ColumnKind.List(_) => listKind
          case other => notFor(name, other)
        val (ready, wanted) =
          if SqlParams.isNull(value) then SqlParams.nullColumn(kind.element, placed)
          else SqlExpr.side(value, placed)
        ready.bind(checked(ready, at, wanted, ColumnExpr.ListPosition(at, wanted), name))
      case List(left, right) =>
        val (placed, leftAt) = SqlExpr.side(left, frame)
        val leftKind = SqlConvert.kindAt(placed, leftAt) match
          case listKind @ ColumnKind.List(_) => listKind
          case other => notFor(name, other)
        val (ready, rightAt) =
          if SqlParams.isNull(right) then SqlParams.nullColumn(leftKind, placed)
          else SqlExpr.side(right, placed)
        val expr = name match
          case "list_has_any" => ColumnExpr.ListHasAny(leftAt, rightAt)
          case "list_has_all" => ColumnExpr.ListHasAll(leftAt, rightAt)
          case "list_intersect" => ColumnExpr.ListIntersect(leftAt, rightAt)
          case _ => SqlConvert.unsupported(function)
        ready.bind(checked(ready, leftAt, rightAt, expr, name))
      case _ => SqlConvert.unsupported(function)

  /** The expression when its kinds fit, or a refusal naming the kinds. */
  private def checked(
      frame: SqlConvert.Frame,
      first: Int,
      second: Int,
      expr: ColumnExpr,
      name: String,
  ): ColumnExpr =
    if ColumnExpr.resultKind(expr, SqlConvert.schema(frame)).isEmpty then
      throw ScarletFailure.unsupported(
        s"$name of ${SqlConvert.kindAt(frame, first).label} and " +
          s"${SqlConvert.kindAt(frame, second).label} is not supported",
      )
    else expr

  private def notFor(name: String, kind: ColumnKind): Nothing =
    throw ScarletFailure.unsupported(s"$name of ${kind.label} is not supported")

  private def lower(name: String): String = name.toLowerCase(Locale.ROOT)
