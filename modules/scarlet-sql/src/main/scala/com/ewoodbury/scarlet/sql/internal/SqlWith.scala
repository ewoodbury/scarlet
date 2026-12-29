package com.ewoodbury.scarlet.sql.internal

import scala.jdk.CollectionConverters.*

import net.sf.jsqlparser.statement.select.*

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{ScarletFailure, WideFields}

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
          val name = SqlCte.nameOf(item)
          if seen.exists(already => already.equalsIgnoreCase(name)) then
            throw ScarletFailure.user(s"duplicate CTE name $name")
          val built = if item.isRecursive then SqlRecursive.rows(item, acc) else rowsOf(item, acc)
          val rows =
            if !explainOnly && !item.isRecursive && references(listed, select, name) >= 2 then
              SqlShared.materialize(built)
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
  private def references(items: Vector[WithItem[?]], select: Select, name: String): Int =
    SqlCte.references(select, name, deep = true) +
      items
        .flatMap(item => Option(item.getSelect))
        .map(body => SqlCte.references(body, name, deep = true))
        .sum

  private def rowsOf(
      item: WithItem[?],
      tables: Map[String, Dataset[Row]],
  ): Dataset[Row] =
    val select = item.getSelect
    if select == null then SqlConvert.unsupported(item)
    val rows = rowsOfSelect(select, tables, item)
    if Option(item.getWithItemList).map(_.isEmpty).getOrElse(true) then rows
    else
      val fields = WideFields.known(rows.plan).getOrElse(SqlConvert.unsupported(item))
      rows.projectColumns(
        SqlCte.cteNames(item, fields).zipWithIndex.map((name, ordinal) => (ordinal, name)),
      )

  private def rowsOfSelect(
      select: ParenthesedSelect,
      tables: Map[String, Dataset[Row]],
      node: WithItem[?],
  ): Dataset[Row] =
    val inner = select.getPlainSelect
    val nested = select.getSelect
    if inner != null then
      SqlShared.rowsOnly(inner, tables, node) {
        SqlConvert.convert(inner, tables, explainOnly = SqlConvert.explaining.value)
      }
    else
      nested match
        case set: SetOperationList =>
          SqlShared.rowsOnly(set, tables, node) {
            SqlUnion(set, tables, explainOnly = SqlConvert.explaining.value)
          }
        case plain: PlainSelect =>
          SqlShared.rowsOnly(plain, tables, node) {
            SqlConvert.convert(plain, tables, explainOnly = SqlConvert.explaining.value)
          }
        case other => SqlConvert.unsupported(other)
