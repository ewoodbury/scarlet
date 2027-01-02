package com.ewoodbury.scarlet.sql.internal

import scala.jdk.CollectionConverters.*

import net.sf.jsqlparser.expression.*
import net.sf.jsqlparser.expression.operators.relational.ExpressionList
import net.sf.jsqlparser.statement.select.Values

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{ColumnLiteral, DecimalRules, ScarletFailure, WideInput}

/** A `VALUES` list in `FROM`. Every cell is a literal. */
private[sql] object SqlValues:

  /** A literal VALUES list, widened per column across rows. An alias renames the output. */
  def valuesOf(values: Values, alias: Alias): (String, Dataset[Row]) =
    val name =
      Option(alias).flatMap(a => Option(SqlNames.alias(a))).filter(_.nonEmpty).getOrElse("values")
    (name, renameValues(ofColumns(inputsOf(values, "col")), alias))

  /** A literal VALUES list with DuckDB's unnamed column names: `column0`, `column1`, and so on. */
  def valuesUnnamed(values: Values): Dataset[Row] =
    ofColumns(inputsOf(values, "column"), 1)

  private def inputsOf(values: Values, prefix: String): Vector[WideInput] =
    val rawRows =
      Option(values.getExpressions).map(_.asScala.toVector).getOrElse(Vector.empty[Expression])
    if rawRows.isEmpty then SqlConvert.unsupported(values)
    // A single row arrives as its bare expressions; multiple rows arrive as one list per row.
    val rowsExpressions: Vector[Vector[Expression]] = rawRows.lift(0) match
      case Some(_: ExpressionList[?]) =>
        rawRows.map {
          case list: ExpressionList[?] => list.asScala.toVector
          case other => SqlConvert.unsupported(other)
        }
      case _ => Vector(rawRows)
    val cellsRows = rowsExpressions.map(row => row.map(valueCell))
    val width = cellsRows.headOption.map(_.size).getOrElse(0)
    if width == 0 || cellsRows.exists(_.size != width) then
      throw ScarletFailure.user("values rows must all have the same width")
    val columns = (0 until width).map { index =>
      kindOf(cellsRows.flatMap(row => row.lift(index).flatten))
    }.toVector
    columns.zipWithIndex.map { (kind, index) =>
      val cells = cellsRows.map { row =>
        row.lift(index).flatten.map(widenCell(_, kind)).getOrElse(Cell.Null)
      }
      WideInput.ofCells(ColumnField(s"$prefix$index", kind), cells)
    }

  /** A literal cell. Anything computed stays refused. */
  private def valueCell(expr: Expression): Option[ColumnLiteral] = expr match
    case _: NullValue => None
    case value: LongValue => Some(SqlExpr.intLiteral(value.getValue))
    case value: DoubleValue => Some(DecimalLiteral.parse(value.toString))
    case value: StringValue =>
      val text = value.getValue
      if text == null then SqlConvert.unsupported(value) else Some(ColumnLiteral.Utf8(text))
    case value: BooleanValue => Some(ColumnLiteral.Bool(value.getValue))
    case signed: SignedExpression if signed.getSign == '-' || signed.getSign == '+' =>
      signed.getExpression match
        case inner: LongValue =>
          if signed.getSign == '-' then Some(SqlExpr.intLiteral(-inner.getValue))
          else Some(SqlExpr.intLiteral(inner.getValue))
        case inner: DoubleValue =>
          val parsed = DecimalLiteral.parse(inner.toString)
          if signed.getSign == '-' then Some(DecimalLiteral.negate(parsed)) else Some(parsed)
        case other => SqlConvert.unsupported(other)
    case other => SqlConvert.unsupported(other)

  private def kindOf(literals: Vector[ColumnLiteral]): ColumnKind =
    if literals.isEmpty then ColumnKind.Utf8
    else if literals.forall(isNumeric) then
      if literals.exists(isDecimal) then
        val scale =
          literals.collect { case ColumnLiteral.Decimal(_, s, _) => s }.foldLeft(0)(math.max)
        val precision = literals
          .map {
            case ColumnLiteral.Decimal(p, _, _) => p
            case ColumnLiteral.Int32(v) => digits(v.toLong) + scale
            case ColumnLiteral.Int64(v) => digits(v) + scale
            case _ => scale
          }
          .foldLeft(0)(math.max)
        ColumnKind.Decimal(precision, scale)
      else if literals.exists { case ColumnLiteral.Int64(_) => true; case _ => false } then
        ColumnKind.Int64
      else ColumnKind.Int32
    else if literals.forall { case _: ColumnLiteral.Utf8 => true; case _ => false } then
      ColumnKind.Utf8
    else if literals.forall { case _: ColumnLiteral.Bool => true; case _ => false } then
      ColumnKind.Bool
    else throw ScarletFailure.user("values rows mix kinds in one column")

  private def isNumeric(literal: ColumnLiteral): Boolean = literal match
    case _: ColumnLiteral.Int32 | _: ColumnLiteral.Int64 | _: ColumnLiteral.Decimal => true
    case _ => false

  private def isDecimal(literal: ColumnLiteral): Boolean = literal match
    case _: ColumnLiteral.Decimal => true
    case _ => false

  private def digits(value: Long): Int = value.toString.replaceFirst("^-", "").length

  private def widenCell(literal: ColumnLiteral, kind: ColumnKind): Cell = kind match
    case ColumnKind.Int32 => Cell.Int32(intValue(literal).toInt)
    case ColumnKind.Int64 => Cell.Int64(intValue(literal))
    case ColumnKind.Decimal(precision, scale) =>
      Cell.Decimal(precision, scale, decimalAt(literal, precision, scale))
    case ColumnKind.Utf8 =>
      literal match
        case ColumnLiteral.Utf8(text) => Cell.Utf8(text)
        case _ => throw ScarletFailure.user("values rows mix kinds in one column")
    case ColumnKind.Bool =>
      literal match
        case ColumnLiteral.Bool(flag) => Cell.Bool(flag)
        case _ => throw ScarletFailure.user("values rows mix kinds in one column")
    case _ => throw ScarletFailure.user("values rows mix kinds in one column")

  private def intValue(literal: ColumnLiteral): Long = literal match
    case ColumnLiteral.Int32(value) => value.toLong
    case ColumnLiteral.Int64(value) => value
    case _ => throw ScarletFailure.user("values rows mix kinds in one column")

  private def decimalAt(literal: ColumnLiteral, precision: Int, scale: Int): Long =
    literal match
      case ColumnLiteral.Int32(value) => DecimalRules.fromLong(value.toLong, precision, scale)
      case ColumnLiteral.Int64(value) => DecimalRules.fromLong(value, precision, scale)
      case ColumnLiteral.Decimal(_, sourceScale, unscaled) =>
        if sourceScale == scale then
          if DecimalRules.fits(unscaled, precision) then unscaled
          else
            throw ScarletFailure.user(s"values decimal does not fit decimal($precision, $scale)")
        else if sourceScale < scale then
          val widened = unscaled * DecimalRules.pow10(scale - sourceScale)
          if DecimalRules.fits(widened, precision) then widened
          else
            throw ScarletFailure.user(s"values decimal does not fit decimal($precision, $scale)")
        else throw ScarletFailure.user("values decimal does not fit the widened scale")
      case _ => throw ScarletFailure.user("values rows mix kinds in one column")

  /** An alias column list must match the values width. The same names stay as they are. */
  private def renameValues(
      rows: Dataset[Row],
      alias: Alias,
  ): Dataset[Row] =
    val listed = Option(alias).flatMap(a => Option(a.getAliasColumns))
    val columns = listed.map(_.asScala.toVector).getOrElse(Vector.empty[Alias.AliasColumn])
    if columns.isEmpty then rows
    else
      val fields = SqlConvert.fieldsOf(rows)
      if columns.size != fields.size then
        throw ScarletFailure.user("the values alias names a different width")
      val spec = columns.zipWithIndex.map { (column, index) =>
        val renamed = SqlNames.bare(column.name)
        if renamed == null || renamed.isEmpty then SqlConvert.unsupported(alias)
        else (index, renamed)
      }
      val same = spec.zipWithIndex.forall { case ((ordinal, renamed), index) =>
        ordinal == index && fields.lift(index).exists(_.name.equalsIgnoreCase(renamed))
      }
      if same then rows else rows.projectColumns(spec)
