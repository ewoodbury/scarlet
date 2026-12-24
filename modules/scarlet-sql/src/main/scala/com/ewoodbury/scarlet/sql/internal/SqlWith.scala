package com.ewoodbury.scarlet.sql.internal

import scala.jdk.CollectionConverters.*

import net.sf.jsqlparser.schema.Column
import net.sf.jsqlparser.statement.select.*

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{ScarletFailure, WideFields}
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
  ): Map[String, Dataset[Row]] =
    val items = select.getWithItemsList
    if items == null || items.isEmpty then tables
    else if items.size > 1 && items.asScala.exists(_.isRecursive) then
      throw ScarletFailure.user("a recursive with has one name")
    else
      items.asScala.toVector
        .foldLeft((tables, Set.empty[String])) { (state, item) =>
          val (acc, seen) = state
          val name = nameOf(item)
          if seen.exists(already => already.equalsIgnoreCase(name)) then
            throw ScarletFailure.user(s"duplicate CTE name $name")
          val rows = if item.isRecursive then SqlRecursive.rows(item, acc) else rowsOf(item, acc)
          (acc + (name -> rows), seen + name)
        }
        ._1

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
      if inner != null then SqlConvert.convert(inner, tables, explainOnly = false)
      else
        nested match
          case set: SetOperationList => SqlUnion(set, tables, explainOnly = false)
          case plain: PlainSelect => SqlConvert.convert(plain, tables, explainOnly = false)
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
