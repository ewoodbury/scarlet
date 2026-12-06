package com.ewoodbury.scarlet.sql

import scala.jdk.CollectionConverters.*

import net.sf.jsqlparser.expression.Alias
import net.sf.jsqlparser.statement.select.{ParenthesedSelect, PlainSelect, SetOperationList}

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*

/**
 * A parenthesized select in FROM.
 *
 * The alias is the table name. A column list renames the output. This path does not see the outer
 * row. A correlated LATERAL subquery is joined in [[SqlLateral]]. A set operation body binds
 * through [[SqlUnion]]. A missing alias, a pivot, and a LATERAL values list name the node.
 */
private object SqlDerived:

  private[sql] def open(
      select: ParenthesedSelect,
      tables: Map[String, DistCollection[WideRow]],
  ): (String, DistCollection[WideRow]) =
    if select.getPivot != null || select.getUnPivot != null then SqlConvert.unsupported(select)
    val alias = select.getAlias
    if alias == null then SqlConvert.unsupported(select)
    val name = alias.getName
    if name == null || name.isEmpty then SqlConvert.unsupported(select)
    select.getSelect match
      case plain: PlainSelect =>
        val rows = SqlConvert.convert(plain, tables) match
          case SqlResult.Rows(built) => built
          case SqlResult.Value(_, _) => SqlConvert.unsupported(select)
        (name, rename(rows, alias))
      case set: SetOperationList =>
        val rows = SqlUnion(set, tables) match
          case SqlResult.Rows(built) => built
          case SqlResult.Value(_, _) => SqlConvert.unsupported(select)
        (name, rename(rows, alias))
      case _ => SqlConvert.unsupported(select)

  /** A column list must match the inner width. The same names stay as they are. */
  private def rename(rows: DistCollection[WideRow], alias: Alias): DistCollection[WideRow] =
    val listed = alias.getAliasColumns
    val columns = if listed == null then Vector.empty else listed.asScala.toVector
    if columns.isEmpty then rows
    else
      val fields = WideFields
        .known(rows.plan)
        .getOrElse(
          throw new IllegalArgumentException("the table has no wide schema"),
        )
      if columns.size != fields.size then
        throw new IllegalArgumentException("the derived table names a different width")
      val spec = columns.zipWithIndex.map { (column, index) =>
        val renamed = column.name
        if renamed == null || renamed.isEmpty then SqlConvert.unsupported(alias)
        else (index, renamed)
      }
      val same = spec.zipWithIndex.forall { case ((ordinal, renamed), index) =>
        ordinal == index && fields.lift(index).exists(_.name.equalsIgnoreCase(renamed))
      }
      if same then rows else rows.projectColumns(spec)
