package com.ewoodbury.scarlet.sql.internal

import scala.jdk.CollectionConverters.*

import net.sf.jsqlparser.expression.Expression
import net.sf.jsqlparser.schema.{Column, Table}
import net.sf.jsqlparser.statement.select.{Join, ParenthesedSelect, PlainSelect}

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*
import com.ewoodbury.scarlet.sql.QueryResult

/**
 * The one cell of an uncorrelated scalar subquery.
 *
 * A long value is stored in the outer column's kind, as a direct aggregate already was. A decimal
 * or float cell keeps its own kind. Zero rows, and a null cell, match nothing. Two or more rows
 * fail the query. The inner select runs once. A join that does not name an outer column is not
 * correlated. A comma join has no ON clause. A column of the outer query is still correlated.
 */
private[sql] object SqlScalar:

  enum Found:
    case Kept(literal: ColumnLiteral)
    case Unknown

  def found(expr: Expression, outer: SqlConvert.Frame, kind: ColumnKind): Option[Found] =
    SqlConvert.unwrap(expr) match
      case select: ParenthesedSelect => Some(read(select, outer, kind))
      case _ => None

  /** The scalar as one column on `frame`. Zero rows are null of the inner kind. */
  def column(expr: Expression, frame: SqlConvert.Frame): Option[(SqlConvert.Frame, Int)] =
    SqlConvert.unwrap(expr) match
      case select: ParenthesedSelect => Some(placed(select, frame))
      case _ => None

  /** A column filter when the kinds match. Otherwise a compare, which can widen. */
  def apply(
      frame: SqlConvert.Frame,
      ordinal: Int,
      op: CompareOp,
      found: Found,
  ): SqlConvert.Frame = found match
    case Found.Unknown => SqlParams.nothing(frame)
    case Found.Kept(literal) =>
      val compare = ColumnCompare(op, literal)
      if compare.allows(SqlConvert.kindAt(frame, ordinal)) then frame.filter(ordinal, compare)
      else
        val (withLit, litAt) = frame.bind(ColumnExpr.Lit(literal))
        val (marked, flag) = withLit.bind(ColumnExpr.Compare(op, ordinal, litAt))
        marked.filter(flag, ColumnCompare(CompareOp.Eq, ColumnLiteral.Bool(true)))

  private def read(
      select: ParenthesedSelect,
      outer: SqlConvert.Frame,
      kind: ColumnKind,
  ): Found =
    val plain = select.getPlainSelect
    if plain == null then SqlConvert.unsupported(select)
    else if correlated(plain, outer) then
      throw ScarletFailure.unsupported("a correlated subquery is not supported")
    else
      SqlShared.rows(select, outer.tables, SqlConvert.explaining.value) {
        SqlConvert.convert(plain, outer.tables, explainOnly = SqlConvert.explaining.value)
      } match
        case QueryResult.Value(Some(result), _) => Found.Kept(SqlExpr.literalFor(result, kind))
        case QueryResult.Value(None, _) => Found.Unknown
        case QueryResult.Rows(rows) if SqlConvert.explaining.value => Found.Unknown
        case QueryResult.Rows(rows) => oneRow(SqlRel.limit(rows, 2), kind)

  private def oneRow(rows: Dataset[Row], kind: ColumnKind): Found =
    rows.collect().toList match
      case Nil => Found.Unknown
      case List(row) => oneCell(row, kind)
      case _ => tooMany()

  private def placed(
      select: ParenthesedSelect,
      frame: SqlConvert.Frame,
  ): (SqlConvert.Frame, Int) =
    val plain = select.getPlainSelect
    if plain == null then SqlConvert.unsupported(select)
    else if correlated(plain, frame) then
      throw ScarletFailure.unsupported("a correlated subquery is not supported")
    else
      SqlShared.rows(select, frame.tables, SqlConvert.explaining.value) {
        SqlConvert.convert(plain, frame.tables, explainOnly = SqlConvert.explaining.value)
      } match
        case QueryResult.Value(Some(result), _) =>
          frame.bind(ColumnExpr.Lit(SqlExpr.literalFor(result, ColumnKind.Int64)))
        case QueryResult.Value(None, _) => SqlParams.nullColumn(ColumnKind.Int64, frame)
        case QueryResult.Rows(rows) if SqlConvert.explaining.value =>
          SqlParams.nullColumn(onlyKind(rows), frame)
        case QueryResult.Rows(rows) => placeRows(SqlRel.limit(rows, 2), frame)

  private def placeRows(
      rows: Dataset[Row],
      frame: SqlConvert.Frame,
  ): (SqlConvert.Frame, Int) =
    val kind = onlyKind(rows)
    rows.collect().toList match
      case Nil => SqlParams.nullColumn(kind, frame)
      case List(row) =>
        row.cells match
          case Vector(Cell.Null) => SqlParams.nullColumn(kind, frame)
          case _ => frame.bind(ColumnExpr.Lit(native(row)))
      case _ => tooMany()

  private def onlyKind(rows: Dataset[Row]): ColumnKind =
    WideFields.known(rows.plan) match
      case Some(Vector(field)) => field.kind
      case _ => throw ScarletFailure.user("a scalar subquery must be one column")

  private def native(row: Row): ColumnLiteral = row.cells match
    case Vector(Cell.Int32(value)) => ColumnLiteral.Int32(value)
    case Vector(Cell.Int64(value)) => ColumnLiteral.Int64(value)
    case Vector(Cell.Decimal(precision, scale, value)) =>
      ColumnLiteral.Decimal(precision, scale, value)
    case Vector(Cell.WideDecimal(precision, scale, value)) =>
      ColumnLiteral.WideDecimal(precision, scale, value)
    case Vector(Cell.Float64(value)) => ColumnLiteral.Float64(value)
    case Vector(Cell.Float32(value)) => ColumnLiteral.Float32(value)
    case Vector(Cell.Bool(value)) => ColumnLiteral.Bool(value)
    case Vector(Cell.Utf8(value)) => ColumnLiteral.Utf8(value)
    case Vector(Cell.Date(value)) => ColumnLiteral.Date(value)
    case Vector(Cell.Timestamp(value)) => ColumnLiteral.Timestamp(value)
    case Vector(Cell.Time(value)) => ColumnLiteral.Time(value)
    case Vector(Cell.Binary(value)) => ColumnLiteral.Binary(value)
    case Vector(Cell.Uuid(msb, lsb)) => ColumnLiteral.Uuid(msb, lsb)
    case _ => throw ScarletFailure.user("a scalar subquery must be one column")

  private def tooMany(): Nothing =
    throw ScarletFailure.user("a scalar subquery returned more than one row")

  private def oneCell(row: Row, kind: ColumnKind): Found = row.cells match
    case Vector(Cell.Null) => Found.Unknown
    case Vector(Cell.Decimal(precision, scale, value)) =>
      Found.Kept(ColumnLiteral.Decimal(precision, scale, value))
    case Vector(Cell.WideDecimal(precision, scale, value)) =>
      Found.Kept(ColumnLiteral.WideDecimal(precision, scale, value))
    case Vector(Cell.Float64(value)) => Found.Kept(ColumnLiteral.Float64(value))
    case Vector(Cell.Float32(value)) => Found.Kept(ColumnLiteral.Float32(value))
    case Vector(Cell.Bool(value)) => Found.Kept(ColumnLiteral.Bool(value))
    case Vector(Cell.Utf8(value)) => Found.Kept(ColumnLiteral.Utf8(value))
    case Vector(Cell.Date(value)) => Found.Kept(ColumnLiteral.Date(value))
    case Vector(Cell.Timestamp(value)) => Found.Kept(ColumnLiteral.Timestamp(value))
    case Vector(Cell.Time(value)) => Found.Kept(ColumnLiteral.Time(value))
    case Vector(Cell.Binary(value)) => Found.Kept(ColumnLiteral.Binary(value))
    case Vector(Cell.Uuid(msb, lsb)) => Found.Kept(ColumnLiteral.Uuid(msb, lsb))
    case Vector(Cell.Int32(value)) => Found.Kept(SqlExpr.literalFor(value.toLong, kind))
    case Vector(Cell.Int64(value)) => Found.Kept(SqlExpr.literalFor(value, kind))
    case _ => throw ScarletFailure.user("a scalar subquery must be one column")

  /**
   * A derived from cannot see the outer row. Any other from is correlated when it names a column
   * the outer query has and this from does not.
   */
  private def correlated(plain: PlainSelect, outer: SqlConvert.Frame): Boolean =
    val from = plain.getFromItem
    if from == null || derived(from) then false
    else
      val inner = relationNames(from, plain.getJoins)
      columnsOf(plain).exists(column => outerOnly(column, inner, outer))

  private def derived(from: net.sf.jsqlparser.statement.select.FromItem): Boolean = from match
    case _: ParenthesedSelect => true
    case _ => false

  private def columnsOf(plain: PlainSelect): List[Column] =
    val selected = SqlConvert.itemsOf(plain).flatMap { item =>
      val expression = item.getExpression
      if expression == null then Nil else SqlCommaLink.columnsIn(expression)
    }
    val joins = plain.getJoins
    val on =
      if joins == null then Nil
      else joins.asScala.toList.flatMap(join => onColumns(join))
    SqlCommaLink.columnsIn(plain.getWhere) ++ SqlCommaLink.columnsIn(
      plain.getHaving,
    ) ++ selected ++ on

  /** A comma join stores no ON clause. An explicit join still names the columns it matches. */
  private def onColumns(join: Join): List[Column] =
    val expressions = join.getOnExpressions
    if expressions == null || expressions.isEmpty then Nil
    else expressions.asScala.toList.flatMap(expr => SqlCommaLink.columnsIn(expr))

  private def outerOnly(column: Column, inner: Set[String], outer: SqlConvert.Frame): Boolean =
    val name = SqlNames.column(column)
    if name == null then false
    else
      qualifier(column) match
        case Some(table) => !has(inner, table) && has(outer.names, table)
        case None =>
          schemaHas(outer, name) && !innerHas(inner, outer.tables, name)

  private def relationNames(
      from: net.sf.jsqlparser.statement.select.FromItem,
      joins: java.util.List[Join],
  ): Set[String] =
    val extra =
      if joins == null then Set.empty[String]
      else joins.asScala.flatMap(join => label(join.getRightItem)).toSet
    label(from).toSet ++ extra

  private def label(from: net.sf.jsqlparser.statement.select.FromItem): Option[String] =
    from match
      case table: Table =>
        Option(table.getAlias)
          .flatMap(a => Option(SqlNames.alias(a)))
          .filter(_.nonEmpty)
          .orElse(Option(SqlNames.table(table)).filter(_.nonEmpty))
      case _ => None

  private def qualifier(column: Column): Option[String] =
    Option(column.getTable).flatMap(t => Option(SqlNames.table(t))).filter(_.nonEmpty)

  private def has(names: Set[String], name: String): Boolean =
    names.exists(known => known.equalsIgnoreCase(name))

  private def schemaHas(frame: SqlConvert.Frame, name: String): Boolean =
    SqlConvert.schema(frame).exists(field => field.name.equalsIgnoreCase(name))

  private def innerHas(
      inner: Set[String],
      tables: Map[String, Dataset[Row]],
      name: String,
  ): Boolean =
    inner.exists { table =>
      val rows = tables.collectFirst {
        case (stored, found) if stored.equalsIgnoreCase(table) => found
      }
      rows.exists { collection =>
        WideFields.known(collection.plan).exists { fields =>
          fields.exists(field => field.name.equalsIgnoreCase(name))
        }
      }
    }
