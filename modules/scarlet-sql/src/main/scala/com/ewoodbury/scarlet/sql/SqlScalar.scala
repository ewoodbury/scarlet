package com.ewoodbury.scarlet.sql

import scala.jdk.CollectionConverters.*

import net.sf.jsqlparser.expression.Expression
import net.sf.jsqlparser.schema.{Column, Table}
import net.sf.jsqlparser.statement.select.{Join, ParenthesedSelect, PlainSelect}

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*

/**
 * The one cell of an uncorrelated scalar subquery.
 *
 * A long value is stored in the outer column's kind, as a direct aggregate already was. A decimal
 * or float cell keeps its own kind. A null cell matches nothing. A join that does not name an
 * outer column is not correlated. A comma join has no ON clause. A column of the outer query is
 * still correlated.
 */
private[sql] object SqlScalar:

  enum Found:
    case Kept(literal: ColumnLiteral)
    case Unknown

  def found(expr: Expression, outer: SqlConvert.Frame, kind: ColumnKind): Option[Found] =
    SqlConvert.unwrap(expr) match
      case select: ParenthesedSelect => Some(read(select, outer, kind))
      case _ => None

  /** A column filter when the kinds match. Otherwise a compare, which can widen. */
  def apply(
      frame: SqlConvert.Frame,
      ordinal: Int,
      op: CompareOp,
      found: Found,
  ): SqlConvert.Frame = found match
    case Found.Unknown => nothing(frame)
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
      throw new IllegalArgumentException("a correlated subquery is not supported")
    else
      SqlConvert.convert(plain, outer.tables) match
        case SqlResult.Value(result, _) => Found.Kept(SqlExpr.literalFor(result, kind))
        case SqlResult.Rows(rows) => oneRow(rows, kind)

  private def oneRow(rows: DistCollection[WideRow], kind: ColumnKind): Found =
    rows.collect().toList match
      case List(row) => oneCell(row, kind)
      case _ =>
        throw new IllegalArgumentException("a scalar subquery must be one aggregate")

  private def oneCell(row: WideRow, kind: ColumnKind): Found = row.cells match
    case Vector(Cell.Null) => Found.Unknown
    case Vector(Cell.Decimal(precision, scale, value)) =>
      Found.Kept(ColumnLiteral.Decimal(precision, scale, value))
    case Vector(Cell.Float64(value)) => Found.Kept(ColumnLiteral.Float64(value))
    case Vector(Cell.Float32(value)) => Found.Kept(ColumnLiteral.Float64(value.toDouble))
    case Vector(Cell.Int32(value)) => Found.Kept(SqlExpr.literalFor(value.toLong, kind))
    case Vector(Cell.Int64(value)) => Found.Kept(SqlExpr.literalFor(value, kind))
    case _ =>
      throw new IllegalArgumentException("a scalar subquery must be one aggregate")

  private def nothing(frame: SqlConvert.Frame): SqlConvert.Frame =
    val (bound, ordinal) = frame.bind(ColumnExpr.Lit(ColumnLiteral.Bool(false)))
    bound.filter(ordinal, ColumnCompare(CompareOp.Eq, ColumnLiteral.Bool(true)))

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
      if expression == null then Nil else SqlFrom.columnsIn(expression)
    }
    val joins = plain.getJoins
    val on =
      if joins == null then Nil
      else joins.asScala.toList.flatMap(join => onColumns(join))
    SqlFrom.columnsIn(plain.getWhere) ++ SqlFrom.columnsIn(plain.getHaving) ++ selected ++ on

  /** A comma join stores no ON clause. An explicit join still names the columns it matches. */
  private def onColumns(join: Join): List[Column] =
    val expressions = join.getOnExpressions
    if expressions == null || expressions.isEmpty then Nil
    else expressions.asScala.toList.flatMap(expr => SqlFrom.columnsIn(expr))

  private def outerOnly(column: Column, inner: Set[String], outer: SqlConvert.Frame): Boolean =
    val name = column.getColumnName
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
        val alias = table.getAlias
        val named = if alias == null then null else alias.getName
        if named != null && named.nonEmpty then Some(named)
        else
          val stored = table.getName
          if stored == null || stored.isEmpty then None else Some(stored)
      case _ => None

  private def qualifier(column: Column): Option[String] =
    val table = column.getTable
    val name = if table == null then null else table.getName
    if name == null || name.isEmpty then None else Some(name)

  private def has(names: Set[String], name: String): Boolean =
    names.exists(known => known.equalsIgnoreCase(name))

  private def schemaHas(frame: SqlConvert.Frame, name: String): Boolean =
    SqlConvert.schema(frame).exists(field => field.name.equalsIgnoreCase(name))

  private def innerHas(
      inner: Set[String],
      tables: Map[String, DistCollection[WideRow]],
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
