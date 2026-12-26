package com.ewoodbury.scarlet.sql.internal

import scala.jdk.CollectionConverters.*

import net.sf.jsqlparser.schema.{Column, Table}
import net.sf.jsqlparser.statement.select.*

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{ScarletFailure, WideFields, WideInput}
import com.ewoodbury.scarlet.sql.QueryResult

/**
 * `WITH` clauses. Each item is a named row select. Later items may use earlier ones. One recursive
 * name is `UNION ALL`: the seed runs once, and each step reads only the previous step. Column
 * aliases, when present, rename the CTE output.
 */
private[sql] object SqlWith:

  def bind(
      select: Select,
      tables: Map[String, Dataset[Row]],
      explainOnly: Boolean = false,
  ): Map[String, Dataset[Row]] =
    val items = select.getWithItemsList
    if items == null || items.isEmpty then tables
    else if items.size > 1 && items.asScala.exists(_.isRecursive) then
      throw ScarletFailure.user("a recursive with has one name")
    else
      val listed = items.asScala.toVector
      listed
        .foldLeft((tables, Set.empty[String])) { (state, item) =>
          val (acc, seen) = state
          val name = nameOf(item)
          if seen.exists(already => already.equalsIgnoreCase(name)) then
            throw ScarletFailure.user(s"duplicate CTE name $name")
          val built = if item.isRecursive then SqlRecursive.rows(item, acc) else rowsOf(item, acc)
          val rows =
            if !explainOnly && !item.isRecursive && references(listed, select, name) >= 2 then
              materialize(built)
            else built
          (acc + (name -> rows), seen + name)
        }
        ._1

  /**
   * A non-recursive CTE referenced more than once in one statement is executed once and reused:
   * its rows are collected here, while binding, and rebuilt as an in-memory wide source. The cache
   * lives only in this `bind` call, so a later statement execution sees current data. References
   * are counted in the main select and in every CTE body; anything the counter cannot see simply
   * keeps the lazy path, which stays correct.
   */
  private def materialize(rows: Dataset[Row]): Dataset[Row] =
    val collected = rows.collect().toVector
    val fields = SqlConvert.fieldsOf(rows)
    val inputs = fields.zipWithIndex.map { (field, ordinal) =>
      WideInput.ofCells(
        field,
        collected.map(row => row.cells.lift(ordinal).getOrElse(Cell.Null)),
      )
    }
    DatasetPlans.ofColumns(inputs, 1)

  private def references(items: Vector[WithItem[?]], select: Select, name: String): Int =
    countIn(select, name) +
      items.flatMap(item => Option(item.getSelect)).map(body => countIn(body, name)).sum

  private def countIn(select: Select, name: String): Int = select match
    case plain: PlainSelect =>
      countFrom(plain.getFromItem, name) + countJoins(plain, name) + countNested(plain, name)
    case wrapped: ParenthesedSelect =>
      val inner =
        if wrapped.getSelect != null then wrapped.getSelect else wrapped.getPlainSelect
      if inner == null then 0 else countIn(inner, name)
    case set: SetOperationList =>
      Option(set.getSelects).map(_.asScala.map(arm => countIn(arm, name)).sum).getOrElse(0)
    case _ => 0

  private def countJoins(plain: PlainSelect, name: String): Int =
    val listed = plain.getJoins
    if listed == null then 0
    else listed.asScala.map(join => countFrom(join.getRightItem, name)).sum

  private def countFrom(item: FromItem, name: String): Int = Option(item) match
    case Some(table: Table) if table.getName != null && table.getName.equalsIgnoreCase(name) => 1
    case Some(wrapped: ParenthesedSelect) => countIn(wrapped, name)
    case _ => 0

  private def countNested(plain: PlainSelect, name: String): Int =
    val where = Option(plain.getWhere).map(countSelects(_, name)).getOrElse(0)
    val selected = SqlConvert
      .itemsOf(plain)
      .map(item => countSelects(SqlConvert.expressionOf(item), name))
      .sum
    where + selected

  private def countSelects(expr: net.sf.jsqlparser.expression.Expression, name: String): Int =
    SqlConvert.unwrap(expr) match
      case select: ParenthesedSelect => countIn(select, name)
      case _ => 0

  private def nameOf(item: WithItem[?]): String =
    val raw =
      Option(item.getUnquotedAliasName).filter(_.nonEmpty).orElse(Option(item.getAliasName))
    raw.filter(_.nonEmpty).getOrElse(SqlConvert.unsupported(item))

  private def rowsOf(
      item: WithItem[?],
      tables: Map[String, Dataset[Row]],
  ): Dataset[Row] =
    val rows = body(item, tables)
    val aliases =
      Option(item.getWithItemList).map(_.asScala.toVector).getOrElse(Vector.empty[SelectItem[?]])
    if aliases.isEmpty then rows
    else
      val fields = WideFields
        .known(rows.plan)
        .getOrElse(SqlConvert.unsupported(item))
      if aliases.size != fields.size then throw ScarletFailure.user("CTE columns disagree")
      val spec = aliases.zipWithIndex.map { (alias, ordinal) =>
        (ordinal, aliasName(alias, item))
      }
      rows.projectColumns(spec)

  private def body(
      item: WithItem[?],
      tables: Map[String, Dataset[Row]],
  ): Dataset[Row] =
    val select = item.getSelect
    if select == null then SqlConvert.unsupported(item)
    rowsOfSelect(select, tables, item)

  private def rowsOfSelect(
      select: ParenthesedSelect,
      tables: Map[String, Dataset[Row]],
      node: WithItem[?],
  ): Dataset[Row] =
    val inner = select.getPlainSelect
    val nested = select.getSelect
    val result =
      if inner != null then
        SqlShared.rows(inner, tables, SqlConvert.explaining.value) {
          SqlConvert.convert(inner, tables, explainOnly = SqlConvert.explaining.value)
        }
      else
        nested match
          case set: SetOperationList =>
            SqlShared.rows(set, tables, SqlConvert.explaining.value) {
              SqlUnion(set, tables, explainOnly = SqlConvert.explaining.value)
            }
          case plain: PlainSelect =>
            SqlShared.rows(plain, tables, SqlConvert.explaining.value) {
              SqlConvert.convert(plain, tables, explainOnly = SqlConvert.explaining.value)
            }
          case other => SqlConvert.unsupported(other)
    result match
      case QueryResult.Rows(rows) => rows
      case QueryResult.Value(_, _) => SqlConvert.unsupported(node)

  private def aliasName(item: SelectItem[?], node: WithItem[?]): String =
    val alias = item.getAlias
    val fromAlias = Option(alias).flatMap(a => Option(a.getName)).filter(_.nonEmpty)
    fromAlias.getOrElse {
      SqlConvert.unwrap(item.getExpression) match
        case column: Column if column.getColumnName != null && column.getColumnName.nonEmpty =>
          column.getColumnName
        case _ => SqlConvert.unsupported(node)
    }
