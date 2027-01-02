package com.ewoodbury.scarlet.sql.internal

import scala.jdk.CollectionConverters.*

import net.sf.jsqlparser.expression.Alias
import net.sf.jsqlparser.statement.select.{ParenthesedSelect, PlainSelect, SetOperationList}

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.ScarletFailure

/**
 * A parenthesized select in FROM.
 *
 * The alias is the table name. A missing alias still binds, under a private name. A column list
 * renames the output. This path does not see the outer row. A correlated LATERAL subquery is
 * joined in [[SqlLateral]]. A set operation body binds through [[SqlUnion]]. Nested parentheses
 * unwrap. A pivot and a LATERAL values list name the node.
 */
private[sql] object SqlDerived:

  private[sql] def open(
      select: ParenthesedSelect,
      tables: Map[String, Dataset[Row]],
  ): (String, Dataset[Row]) =
    if select.getPivot != null || select.getUnPivot != null then SqlConvert.unsupported(select)
    val alias = select.getAlias
    select.getSelect match
      case nested: ParenthesedSelect =>
        // The parsed statement is cached, so a later run sets the same alias again.
        if alias != null then nested.setAlias(alias)
        open(nested, tables)
      case plain: PlainSelect =>
        val rows = SqlShared.rowsOnly(plain, tables, select) {
          SqlConvert.convert(plain, tables, SqlConvert.explaining.value, asRows = true)
        }
        (relationName(select, alias), if alias == null then rows else rename(rows, alias))
      case set: SetOperationList =>
        val rows = SqlShared.rowsOnly(set, tables, select) {
          SqlUnion(set, tables, explainOnly = SqlConvert.explaining.value)
        }
        (relationName(select, alias), if alias == null then rows else rename(rows, alias))
      case _ => SqlConvert.unsupported(select)

  /** A missing alias is a private name. An empty alias still names the node. */
  private def relationName(select: ParenthesedSelect, alias: Alias): String =
    if alias == null then s"~${System.identityHashCode(select)}"
    else
      val name = SqlNames.alias(alias)
      if name == null || name.isEmpty then SqlConvert.unsupported(select) else name

  /**
   * A column list longer than the inner width is refused. A shorter list renames only the leading
   * columns; the rest keep their inner names. The same names stay as they are.
   */
  private def rename(rows: Dataset[Row], alias: Alias): Dataset[Row] =
    val listed = alias.getAliasColumns
    val columns = Option(listed).map(_.asScala.toVector).getOrElse(Vector.empty[Alias.AliasColumn])
    if columns.isEmpty then rows
    else
      val fields = SqlConvert.fieldsOf(rows)
      if columns.size > fields.size then
        throw ScarletFailure.user("the derived table names a different width")
      val spec = columns.zipWithIndex.map { (column, index) =>
        val renamed = SqlNames.bare(column.name)
        if renamed == null || renamed.isEmpty then SqlConvert.unsupported(alias)
        else (index, renamed)
      } ++ fields.drop(columns.size).zipWithIndex.map { case (field, offset) =>
        (columns.size + offset, field.name)
      }
      val same = spec.zipWithIndex.forall { case ((ordinal, renamed), index) =>
        ordinal == index && fields.lift(index).exists(_.name.equalsIgnoreCase(renamed))
      }
      if same then rows else rows.projectColumns(spec)
