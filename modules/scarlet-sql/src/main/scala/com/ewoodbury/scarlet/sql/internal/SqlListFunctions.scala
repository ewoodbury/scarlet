package com.ewoodbury.scarlet.sql.internal

import java.util.Locale

import net.sf.jsqlparser.expression.*

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

/**
 * The list sort and distinct functions: `list_sort`, `list_reverse_sort`, `list_distinct`,
 * `list_unique`, and `list_grade_up`.
 *
 * `list_sort` takes an order (`ASC` or `DESC`) and a null placement (`NULLS FIRST` or
 * `NULLS LAST`), either or both as text literals; the defaults are `ASC` and `NULLS LAST`.
 * `list_reverse_sort` is always descending and takes only the null placement. Elements of nested
 * kinds refuse by name: whole-list ordering is not decided yet.
 */
private[sql] object SqlListFunctions:

  private val names =
    Set("list_sort", "list_reverse_sort", "list_distinct", "list_unique", "list_grade_up")

  def mentioned(function: Function): Boolean =
    function.getName != null && names(lower(function.getName))

  def bind(function: Function, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    SqlConvert.scalarFunction(function)
    if !mentioned(function) then SqlConvert.unsupported(function)
    val name = lower(function.getName)
    name match
      case "list_sort" => sort(SqlConvert.arguments(function), frame, name, reverse = false)
      case "list_reverse_sort" => sort(SqlConvert.arguments(function), frame, name, reverse = true)
      case "list_distinct" => distinct(SqlConvert.arguments(function), frame, name)
      case "list_unique" => unique(SqlConvert.arguments(function), frame, name)
      case "list_grade_up" => gradeUp(SqlConvert.arguments(function), frame, name)
      case _ => SqlConvert.unsupported(function)

  private def sort(
      args: List[Expression],
      frame: SqlConvert.Frame,
      name: String,
      reverse: Boolean,
  ): (SqlConvert.Frame, Int) =
    args match
      case List(listExpr) if SqlParams.isNull(listExpr) =>
        SqlParams.nullColumn(ColumnKind.List(ColumnKind.Int32), frame)
      case List(listExpr) =>
        sorted(listExpr, frame, name, descending = reverse, nullsFirst = false)
      case List(listExpr, first) if !reverse =>
        textOf(first) match
          case Some("ASC") => sorted(listExpr, frame, name, descending = false, nullsFirst = false)
          case Some("DESC") => sorted(listExpr, frame, name, descending = true, nullsFirst = false)
          case Some(other) => notWord(name, other)
          case None => SqlConvert.unsupported(first)
      case List(listExpr, first) =>
        textOf(first) match
          case Some("NULLS FIRST") =>
            sorted(listExpr, frame, name, descending = true, nullsFirst = true)
          case Some("NULLS LAST") =>
            sorted(listExpr, frame, name, descending = true, nullsFirst = false)
          case Some(other) => notWord(name, other)
          case None => SqlConvert.unsupported(first)
      case List(listExpr, order, nullOrder) if !reverse =>
        textOf(order) match
          case Some("ASC") | Some("DESC") =>
            textOf(nullOrder) match
              case Some("NULLS FIRST") =>
                sorted(
                  listExpr,
                  frame,
                  name,
                  descending = orderText(order) == "DESC",
                  nullsFirst = true,
                )
              case Some("NULLS LAST") =>
                sorted(
                  listExpr,
                  frame,
                  name,
                  descending = orderText(order) == "DESC",
                  nullsFirst = false,
                )
              case Some(other) => notWord(name, other)
              case None => SqlConvert.unsupported(nullOrder)
          case Some(other) => notWord(name, other)
          case None => SqlConvert.unsupported(order)
      case _ => SqlConvert.unsupported(name)

  private def sorted(
      listExpr: Expression,
      frame: SqlConvert.Frame,
      name: String,
      descending: Boolean,
      nullsFirst: Boolean,
  ): (SqlConvert.Frame, Int) =
    if SqlParams.isNull(listExpr) then
      SqlParams.nullColumn(ColumnKind.List(ColumnKind.Int32), frame)
    else
      val (placed, ordinal) = SqlExpr.side(listExpr, frame)
      val listKind = SqlConvert.kindAt(placed, ordinal) match
        case list: ColumnKind.List if scalar(list.element) => list
        case list: ColumnKind.List => notFor(name, list)
        case other => notFor(name, other)
      placed.bind(ColumnExpr.ListSort(listKind, ordinal, descending, nullsFirst))

  private def distinct(
      args: List[Expression],
      frame: SqlConvert.Frame,
      name: String,
  ): (SqlConvert.Frame, Int) =
    args match
      case List(arg) if SqlParams.isNull(arg) =>
        SqlParams.nullColumn(ColumnKind.List(ColumnKind.Int32), frame)
      case List(arg) =>
        val (placed, ordinal) = SqlExpr.side(arg, frame)
        val listKind = SqlConvert.kindAt(placed, ordinal) match
          case list: ColumnKind.List if scalar(list.element) => list
          case list: ColumnKind.List => notFor(name, list)
          case other => notFor(name, other)
        placed.bind(ColumnExpr.ListDistinct(listKind, ordinal))
      case _ => SqlConvert.unsupported(name)

  private def unique(
      args: List[Expression],
      frame: SqlConvert.Frame,
      name: String,
  ): (SqlConvert.Frame, Int) =
    args match
      case List(arg) if SqlParams.isNull(arg) =>
        SqlParams.nullColumn(ColumnKind.Int64, frame)
      case List(arg) =>
        val (placed, ordinal) = SqlExpr.side(arg, frame)
        SqlConvert.kindAt(placed, ordinal) match
          case list: ColumnKind.List if scalar(list.element) =>
            placed.bind(ColumnExpr.ListUnique(ordinal))
          case list: ColumnKind.List => notFor(name, list)
          case other => notFor(name, other)
      case _ => SqlConvert.unsupported(name)

  private def gradeUp(
      args: List[Expression],
      frame: SqlConvert.Frame,
      name: String,
  ): (SqlConvert.Frame, Int) =
    args match
      case List(arg) if SqlParams.isNull(arg) =>
        SqlParams.nullColumn(ColumnKind.List(ColumnKind.Int64), frame)
      case List(arg) =>
        val (placed, ordinal) = SqlExpr.side(arg, frame)
        SqlConvert.kindAt(placed, ordinal) match
          case list: ColumnKind.List if scalar(list.element) =>
            placed.bind(ColumnExpr.ListGradeUp(ordinal))
          case list: ColumnKind.List => notFor(name, list)
          case other => notFor(name, other)
      case _ => SqlConvert.unsupported(name)

  /** A text literal as its upper-cased value, or `None` when the argument is not one. */
  private def textOf(expr: Expression): Option[String] =
    SqlConvert.unwrap(expr) match
      case value: StringValue => Some(value.getValue.toUpperCase(Locale.ROOT))
      case _ => None

  private def orderText(expr: Expression): String =
    textOf(expr).getOrElse(SqlConvert.unsupported(expr))

  private def scalar(kind: ColumnKind): Boolean = kind match
    case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float32 | ColumnKind.Float64 |
        ColumnKind.Decimal(_, _) | ColumnKind.Bool | ColumnKind.Utf8 | ColumnKind.Date |
        ColumnKind.Timestamp | ColumnKind.Time | ColumnKind.Binary | ColumnKind.Uuid =>
      true
    case _ => false

  private def notFor(name: String, kind: ColumnKind): Nothing =
    throw ScarletFailure.unsupported(s"$name of ${kind.label} is not supported")

  private def notWord(name: String, word: String): Nothing =
    throw ScarletFailure.unsupported(s"$name with $word is not supported")

  private def lower(name: String): String = name.toLowerCase(Locale.ROOT)
