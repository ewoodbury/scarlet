package com.ewoodbury.scarlet.sql.internal

import java.util.Locale

import net.sf.jsqlparser.expression.{CastExpression, Expression, StringValue}
import net.sf.jsqlparser.statement.create.table.ColDataType

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{ColumnExpr, DecimalRules}

/**
 * `CAST` of a column or expression onto the existing [[ColumnExpr.Cast]] compute.
 *
 * Numeric conversions that the kernel already runs and that agree with DuckDB: int and long among
 * themselves; int, long, float, or double to float or double; int or long to `decimal(p, s)`;
 * decimal to double. A string casts to int, long, real, double, or `decimal(p, s)`: spaces, a
 * sign, a fraction, and an exponent follow DuckDB, and a fraction rounds half away from zero.
 * Invalid text and a value that does not fit fail. Float and double cast to `decimal(p, s)` the
 * same way. Float or decimal to an integer is refused, because the kernel drops the fraction
 * toward zero and DuckDB rounds. Temporal conversions: a string to DATE, TIMESTAMP, or TIME parses
 * `YYYY-MM-DD`, `YYYY-MM-DD[T ]HH:MM:SS[.ffffff]`, or `HH:MM:SS[.ffffff]`; DATE to TIMESTAMP is
 * midnight; TIMESTAMP to DATE truncates toward its day, flooring before the epoch; DATE,
 * TIMESTAMP, or TIME to varchar formats, and a date year outside 0001..9999 has no text; a
 * temporal cast to itself is the identity. Timestamp text in this cast uses a space instead of
 * `T`. A number beside a temporal kind is refused in both directions. A date, timestamp, or time
 * literal still folds in [[SqlDate]]. `CAST` to an unsized varchar (`text`, `string`) runs for
 * int, long, bool, string, decimal, date, timestamp, and time: digits, `true`/`false`, identity,
 * the decimal's scale, the I/O text forms, and null stays null. Float to varchar stays refused,
 * because DuckDB prints it differently. `BINARY`, `BYTEA`, and `UUID` targets are the identity for
 * a column of that kind only: a string literal or another kind is refused, and no cast from text
 * to binary or uuid runs. A sized varchar, boolean, or a conversion the kernel does not run names
 * the node. A `decimal` target must name precision and scale, at most 18 digits. A `NULL` operand
 * is a typed null of the target kind, for every target `kindOf` recognizes; a target it does not
 * recognize, such as a sized varchar or a boolean, stays refused.
 */
private[sql] object SqlCast:

  private val DecimalName =
    """(?i)^(decimal|numeric|dec)\s*(?:\(\s*(\d+)\s*(?:,\s*(\d+)\s*)?\))?$""".r

  def bind(cast: CastExpression, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    SqlDate.bindLiteral(cast, frame).getOrElse(column(cast, frame))

  private def column(cast: CastExpression, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    if cast.getFormat != null then SqlConvert.unsupported(cast)
    val inner = cast.getLeftExpression
    if inner == null then SqlConvert.unsupported(cast)
    val to = kindOf(cast.getColDataType).getOrElse(SqlConvert.unsupported(cast))
    if SqlString.isNull(inner) then
      to match
        // `nullColumn` lowers through a case, which has no DATE, TIMESTAMP, or
        // TIME arm; a null text cast to one of those keeps the null instead.
        case ColumnKind.Date | ColumnKind.Timestamp | ColumnKind.Time =>
          val (placed, ordinal) = SqlString.nullText(frame)
          placed.bind(ColumnExpr.Cast(ordinal, to))
        case _ => SqlParams.nullColumn(to, frame)
    else
      timestampVarchar(inner, to, frame) match
        case Some(bound) => bound
        case None =>
          textColumn(cast, inner, to, frame, literalText = stringLiteral(inner))

  /**
   * A whole-second timestamp literal is an int64 second count. Cast to varchar keeps the
   * microsecond value so the text is the timestamp, not those digits.
   */
  private def timestampVarchar(
      inner: Expression,
      to: ColumnKind,
      frame: SqlConvert.Frame,
  ): Option[(SqlConvert.Frame, Int)] =
    if to != ColumnKind.Utf8 then None
    else
      SqlConvert.unwrap(inner) match
        case cast: CastExpression if cast.isTimeStamp =>
          SqlDate.literal(cast, ColumnKind.Timestamp).map { value =>
            val (placed, ordinal) = frame.bind(ColumnExpr.Lit(value))
            placed.bind(ColumnExpr.Cast(ordinal, ColumnKind.Utf8))
          }
        case _ => None

  private def stringLiteral(inner: Expression): Boolean =
    SqlConvert.unwrap(inner) match
      case _: StringValue => true
      case _ => false

  private def textColumn(
      cast: CastExpression,
      inner: Expression,
      to: ColumnKind,
      frame: SqlConvert.Frame,
      literalText: Boolean,
  ): (SqlConvert.Frame, Int) =
    if (to == ColumnKind.Binary || to == ColumnKind.Uuid) && literalText then
      SqlConvert.unsupported(cast)
    // A quoted literal is text. The cast parses it. Date-shaped literals still fold above.
    val (placed, ordinal) =
      if to == ColumnKind.Utf8 || literalText then SqlString.sideText(inner, frame)
      else SqlExpr.side(inner, frame)
    val from = SqlConvert.kindAt(placed, ordinal)
    if !allowed(from, to) then SqlConvert.unsupported(cast)
    placed.bind(ColumnExpr.Cast(ordinal, to))

  private def kindOf(typ: ColDataType): Option[ColumnKind] =
    if typ == null || typ.getDataType == null then None
    else
      val name = typ.getDataType.trim.toLowerCase(Locale.ROOT)
      val sized = typ.getArgumentsStringList != null && !typ.getArgumentsStringList.isEmpty
      name match
        case "varchar" | "text" | "string" | "character varying" if !sized => Some(ColumnKind.Utf8)
        case "int" | "integer" | "int4" | "int32" | "signed" => Some(ColumnKind.Int32)
        case "bigint" | "int8" | "int64" | "long" => Some(ColumnKind.Int64)
        case "real" | "float4" | "float" => Some(ColumnKind.Float32)
        case "double" | "float8" | "double precision" => Some(ColumnKind.Float64)
        case "date" => Some(ColumnKind.Date)
        case "timestamp" | "timestamp without time zone" => Some(ColumnKind.Timestamp)
        case "time" | "time without time zone" => Some(ColumnKind.Time)
        case "binary" | "bytea" if !sized => Some(ColumnKind.Binary)
        case "uuid" if !sized => Some(ColumnKind.Uuid)
        case DecimalName(_, precision, scale) if precision != null =>
          decimalKind(precision, Option(scale).getOrElse("0"))
        case _ => None

  private def decimalKind(precisionText: String, scaleText: String): Option[ColumnKind] =
    try
      val precision = precisionText.toInt
      val scale = scaleText.toInt
      DecimalRules.check(precision, scale)
      Some(ColumnKind.Decimal(precision, scale))
    catch case _: IllegalArgumentException | _: NumberFormatException => None

  private def allowed(from: ColumnKind, to: ColumnKind): Boolean = (from, to) match
    case (
          ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Bool | ColumnKind.Utf8,
          ColumnKind.Utf8,
        ) =>
      true
    case (ColumnKind.Int32 | ColumnKind.Int64, ColumnKind.Decimal(_, _)) => true
    case (ColumnKind.Decimal(_, _), ColumnKind.Float64) => true
    case (ColumnKind.Decimal(_, _), ColumnKind.Utf8) => true
    case (
          ColumnKind.Utf8,
          ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float32 | ColumnKind.Float64,
        ) =>
      true
    case (ColumnKind.Utf8, ColumnKind.Decimal(_, _)) => true
    case (ColumnKind.Float32 | ColumnKind.Float64, ColumnKind.Decimal(_, _)) => true
    case (ColumnKind.Int32 | ColumnKind.Int64, ColumnKind.Int32 | ColumnKind.Int64) => true
    case (
          ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float32 | ColumnKind.Float64,
          ColumnKind.Float32 | ColumnKind.Float64,
        ) =>
      true
    case (ColumnKind.Utf8, ColumnKind.Date | ColumnKind.Timestamp | ColumnKind.Time) => true
    case (ColumnKind.Date, ColumnKind.Timestamp) => true
    case (ColumnKind.Timestamp, ColumnKind.Date) => true
    case (ColumnKind.Date, ColumnKind.Date) => true
    case (ColumnKind.Timestamp, ColumnKind.Timestamp) => true
    case (ColumnKind.Time, ColumnKind.Time) => true
    case (ColumnKind.Date | ColumnKind.Timestamp | ColumnKind.Time, ColumnKind.Utf8) => true
    case (ColumnKind.Binary, ColumnKind.Binary) => true
    case (ColumnKind.Uuid, ColumnKind.Uuid) => true
    case _ => false
