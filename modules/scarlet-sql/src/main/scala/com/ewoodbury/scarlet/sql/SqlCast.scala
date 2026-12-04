package com.ewoodbury.scarlet.sql

import java.util.Locale

import net.sf.jsqlparser.expression.CastExpression
import net.sf.jsqlparser.statement.create.table.ColDataType

import com.ewoodbury.scarlet.core.*

/**
 * `CAST` of a column or expression onto the existing [[ColumnExpr.Cast]] compute.
 *
 * Numeric conversions that the kernel already runs and that agree with DuckDB: int and long among
 * themselves; int, long, float, or double to float or double; int or long to `decimal(p, s)`;
 * decimal to double. Float or decimal to an integer is refused, because the kernel drops the
 * fraction toward zero and DuckDB rounds. A date or timestamp literal still folds in [[SqlDate]].
 * `CAST` to an unsized varchar (`text`, `string`) runs for int, long, bool, and string: digits,
 * `true`/`false`, identity, and null stays null. Float, decimal, and date to varchar stay refused,
 * because DuckDB prints them differently. A sized varchar, boolean, or a conversion the kernel
 * does not run names the node. A `decimal` target must name precision and scale, at most 18
 * digits.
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
    val (placed, ordinal) =
      if to == ColumnKind.Utf8 then
        if SqlString.isNull(inner) then SqlString.nullText(frame)
        else SqlString.sideText(inner, frame)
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
    case (ColumnKind.Int32 | ColumnKind.Int64, ColumnKind.Int32 | ColumnKind.Int64) => true
    case (
          ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float32 | ColumnKind.Float64,
          ColumnKind.Float32 | ColumnKind.Float64,
        ) =>
      true
    case _ => false
