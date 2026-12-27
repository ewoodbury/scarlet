package com.ewoodbury.scarlet.sql.internal

import scala.jdk.CollectionConverters.*

import net.sf.jsqlparser.expression.Alias
import net.sf.jsqlparser.statement.select.{ParenthesedSelect, PlainSelect, SetOperationList}

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.ScarletFailure
import com.ewoodbury.scarlet.sql.QueryResult

/**
 * A parenthesized select in FROM.
 *
 * The alias is the table name. A column list renames the output. This path does not see the outer
 * row. A correlated LATERAL subquery is joined in [[SqlLateral]]. A set operation body binds
 * through [[SqlUnion]]. A missing alias, a pivot, and a LATERAL values list name the node.
 */
private[sql] object SqlDerived:

  private[sql] def open(
      select: ParenthesedSelect,
      tables: Map[String, Dataset[Row]],
  ): (String, Dataset[Row]) =
    if select.getPivot != null || select.getUnPivot != null then SqlConvert.unsupported(select)
    val alias = select.getAlias
    if alias == null then SqlConvert.unsupported(select)
    val name = alias.getName
    if name == null || name.isEmpty then SqlConvert.unsupported(select)
    select.getSelect match
      case plain: PlainSelect =>
        val rows =
          SqlShared.rows(plain, tables, SqlConvert.explaining.value) {
            SqlConvert.convert(plain, tables, explainOnly = SqlConvert.explaining.value)
          } match
            case QueryResult.Rows(built) => built
            case QueryResult.Value(_, _) => SqlConvert.unsupported(select)
        (name, rename(rows, alias))
      case set: SetOperationList =>
        val rows = SqlShared.rows(set, tables, SqlConvert.explaining.value) {
          SqlUnion(set, tables, explainOnly = SqlConvert.explaining.value)
        } match
          case QueryResult.Rows(built) => built
          case QueryResult.Value(_, _) => SqlConvert.unsupported(select)
        (name, rename(rows, alias))
      case _ => SqlConvert.unsupported(select)

  /** A column list must match the inner width. The same names stay as they are. */
  private def rename(rows: Dataset[Row], alias: Alias): Dataset[Row] =
    val listed = alias.getAliasColumns
    val columns = Option(listed).map(_.asScala.toVector).getOrElse(Vector.empty[Alias.AliasColumn])
    if columns.isEmpty then rows
    else
      val fields = SqlConvert.fieldsOf(rows)
      if columns.size != fields.size then
        throw ScarletFailure.user("the derived table names a different width")
      val spec = columns.zipWithIndex.map { (column, index) =>
        val renamed = column.name
        if renamed == null || renamed.isEmpty then SqlConvert.unsupported(alias)
        else (index, renamed)
      }
      val same = spec.zipWithIndex.forall { case ((ordinal, renamed), index) =>
        ordinal == index && fields.lift(index).exists(_.name.equalsIgnoreCase(renamed))
      }
      if same then rows else rows.projectColumns(spec)
