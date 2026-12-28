package com.ewoodbury.scarlet.sql.internal

import net.sf.jsqlparser.expression.{Expression, Function, StringValue}

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{ColumnExpr, ScarletFailure}

/**
 * `POSITION`, `STRPOS`, and `INSTR` of two UTF-8 strings, and the date-part function names `year`,
 * `month`, `day`, `dayofmonth`, `hour`, `minute`, `second`, `quarter`, `week`, `weekofyear`,
 * `dayofweek`, `dayofyear`, `isodow`, and `isoyear` of one date.
 *
 * The result is the 1-based UTF-16 start of the needle, or 0 if it is missing. An empty needle is
 *   1. `POSITION` takes the needle first, only in the `IN` form. `STRPOS` and `INSTR` take the
 *      haystack first. A null side is null. A non-string argument names the kind. The comma form
 *      of `POSITION` is refused, matching DuckDB.
 *
 * A date part binds to the same `ColumnExpr` node `EXTRACT` uses and accepts the same kinds: a day
 * count, an epoch, a date, or a timestamp, plus a time for `hour`, `second`, and `minute`.
 * `minute` also accepts an epoch. Any other kind names the kind. `datepart` is refused.
 * `date_part('part', x)` takes a literal part name and binds to the same nodes as the names above;
 * a non-literal or unknown part stays refused.
 */
private[sql] object SqlPosition:

  def mentioned(function: Function): Boolean =
    val name = function.getName
    SqlString.named(name, "position") || search(name) || datePartOf(name).isDefined ||
    SqlString.named(name, "date_part")

  def bind(function: Function, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    SqlConvert.scalarFunction(function)
    if !mentioned(function) then SqlConvert.unsupported(function)
    val name = function.getName
    if SqlString.named(name, "position") then bindPosition(function, frame)
    else if SqlString.named(name, "date_part") then bindDatePartFunction(function, frame)
    else
      datePartOf(name) match
        case Some((builder, partClass)) => bindDatePart(function, frame, builder, partClass)
        case None => bindSearch(function, frame)

  /** Date-part function names, as `EXTRACT` accepts them, with the kinds each accepts. */
  private val dateParts: Vector[(Vector[String], Int => ColumnExpr, PartClass)] = Vector(
    (Vector("year"), ColumnExpr.Year.apply, PartClass.Normal),
    (Vector("month"), ColumnExpr.Month.apply, PartClass.Normal),
    (Vector("day", "dayofmonth"), ColumnExpr.Day.apply, PartClass.Normal),
    (Vector("hour"), ColumnExpr.Hour.apply, PartClass.Clock),
    (Vector("second"), ColumnExpr.Second.apply, PartClass.Clock),
    (Vector("minute"), ColumnExpr.Minute.apply, PartClass.Minute),
    (Vector("dayofweek"), ColumnExpr.Dow.apply, PartClass.Normal),
    (Vector("dayofyear"), ColumnExpr.Doy.apply, PartClass.Normal),
    (Vector("quarter"), ColumnExpr.Quarter.apply, PartClass.Normal),
    (Vector("week", "weekofyear"), ColumnExpr.Week.apply, PartClass.Normal),
    (Vector("isodow"), ColumnExpr.Isodow.apply, PartClass.Normal),
    (Vector("isoyear"), ColumnExpr.Isoyear.apply, PartClass.Normal),
  )

  private enum PartClass:
    case Normal, Clock, Minute

  private def datePartOf(
      name: String,
  ): Option[(Int => ColumnExpr, PartClass)] =
    dateParts.collectFirst {
      case (names, builder, partClass) if names.exists(SqlString.named(name, _)) =>
        (builder, partClass)
    }

  private def bindDatePart(
      function: Function,
      frame: SqlConvert.Frame,
      builder: Int => ColumnExpr,
      partClass: PartClass,
  ): (SqlConvert.Frame, Int) =
    if function.getNamedParameters != null then SqlConvert.unsupported(function)
    SqlConvert.arguments(function) match
      case List(only) =>
        val (placed, ordinal) = SqlExpr.side(only, frame)
        val kind = SqlConvert.kindAt(placed, ordinal)
        if partKind(kind, partClass) then placed.bind(builder(ordinal))
        else throw ScarletFailure.unsupported(s"${function.getName} of $kind is not supported")
      case _ => SqlConvert.unsupported(function)

  /** `date_part('part', x)`: the part is a literal string naming one of the `dateParts` rows. */
  private def bindDatePartFunction(
      function: Function,
      frame: SqlConvert.Frame,
  ): (SqlConvert.Frame, Int) =
    if function.getNamedParameters != null then SqlConvert.unsupported(function)
    SqlConvert.arguments(function) match
      case List(part, source) =>
        SqlConvert.unwrap(part) match
          case value: StringValue =>
            // `date_part` also takes the EXTRACT short names `dow` and `doy`.
            val partName = value.getValue match
              case text if text != null && text.equalsIgnoreCase("dow") => "dayofweek"
              case text if text != null && text.equalsIgnoreCase("doy") => "dayofyear"
              case text => text
            dateParts.collectFirst {
              case (names, builder, partClass)
                  if names.exists(n => n.equalsIgnoreCase(partName)) =>
                val (placed, ordinal) = SqlExpr.side(source, frame)
                val kind = SqlConvert.kindAt(placed, ordinal)
                if partKind(kind, partClass) then placed.bind(builder(ordinal))
                else
                  throw ScarletFailure.unsupported(
                    s"${function.getName} of $kind is not supported",
                  )
            } match
              case Some(bound) => bound
              case None => SqlConvert.unsupported(function)
          case other => SqlConvert.unsupported(other)
      case _ => SqlConvert.unsupported(function)

  /** Minute keeps an int64 epoch and a time. The other parts use [[dateKind]]. */
  private def partKind(kind: ColumnKind, partClass: PartClass): Boolean =
    partClass match
      case PartClass.Minute =>
        kind match
          case ColumnKind.Int64 | ColumnKind.Date | ColumnKind.Timestamp | ColumnKind.Time => true
          case _ => false
      case PartClass.Clock => dateKind(kind, clock = true)
      case PartClass.Normal => dateKind(kind, clock = false)

  private def dateKind(kind: ColumnKind, clock: Boolean): Boolean = kind match
    case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Date | ColumnKind.Timestamp => true
    case ColumnKind.Time => clock
    case _ => false

  private def bindPosition(function: Function, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    val namedArgs = function.getNamedParameters
    if namedArgs == null then SqlConvert.unsupported(function)
    val names = namedArgs.getNames
    val (needle, source) = SqlString.namedExpressions(namedArgs) match
      case List(first, second) if names != null && names.size == 2 => (first, second)
      case _ => SqlConvert.unsupported(function)
    val inName = names.get(1)
    if inName == null || !inName.equalsIgnoreCase("in") then SqlConvert.unsupported(function)
    place(function, source, needle, frame)

  private def bindSearch(function: Function, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    if function.getNamedParameters != null then SqlConvert.unsupported(function)
    SqlConvert.arguments(function) match
      case List(source, needle) => place(function, source, needle, frame)
      case _ => SqlConvert.unsupported(function)

  private def place(
      function: Function,
      source: Expression,
      needle: Expression,
      frame: SqlConvert.Frame,
  ): (SqlConvert.Frame, Int) =
    if SqlString.isNull(source) || SqlString.isNull(needle) then
      SqlParams.nullColumn(ColumnKind.Int32, frame)
    else
      val name = function.getName
      val (placed, ordinal) = SqlString.sideText(source, frame)
      val (sought, at) = SqlString.sideText(needle, placed)
      SqlString.requireUtf8(placed, ordinal, name)
      SqlString.requireUtf8(sought, at, name)
      sought.bind(ColumnExpr.Position(ordinal, at))

  private def search(name: String): Boolean =
    SqlString.named(name, "strpos") || SqlString.named(name, "instr")
