package com.ewoodbury.scarlet.sql.internal

import net.sf.jsqlparser.schema.Table
import net.sf.jsqlparser.statement.select.{
  AllColumns,
  AllTableColumns,
  FromItem,
  PlainSelect,
  Select,
}

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.Row
import com.ewoodbury.scarlet.core.internal.{ScarletFailure, WideInput}

/**
 * A select with no `FROM` is one row and no user column.
 *
 * The carrier column exists only so the scan has a length. Its name is not a user column, and a
 * bare `SELECT *` stays refused so that column is never published. Literals, casts, and functions
 * then project through the normal path, including inside a CTE, a subquery, or a set operation.
 */
private[sql] object SqlOneRow:

  /** Not a name a statement can write. */
  private val Name = "\u200bone"

  /** True when the frame reads only the carrier column, i.e. the select has no `FROM`. */
  private[sql] def carrierOnly(frame: SqlConvert.Frame): Boolean =
    frame.input.nonEmpty && frame.input.forall(_.name == Column)

  /** Not a name a statement can write. One present value, so the scan has one row. */
  private val Column = "\u200b"

  private val rows: Dataset[Row] =
    DatasetPlans.ofColumns(Vector(WideInput.ints(Column, Array(0))))

  /**
   * When `select` has no from item, give it the carrier and register that table. A from item that
   * is already the carrier is registered again, so a second bind of the same tree still resolves.
   */
  def include(select: Select, tables: Map[String, Dataset[Row]]): Map[String, Dataset[Row]] =
    select match
      case plain: PlainSelect =>
        val from = plain.getFromItem
        if from == null then
          if bareStar(plain) then throw ScarletFailure.unsupported("SELECT * needs a FROM")
          plain.setFromItem(new Table(Name))
          tables + (Name -> rows)
        else if carrier(from) then tables + (Name -> rows)
        else tables
      case _ => tables

  private def carrier(from: FromItem): Boolean = from match
    case table: Table =>
      val name = table.getName
      name != null && name == Name
    case _ => false

  private def bareStar(plain: PlainSelect): Boolean =
    SqlConvert.itemsOf(plain) match
      case List(item) =>
        val expression = item.getExpression
        if expression == null then false
        else
          SqlConvert.unwrap(expression) match
            case _: AllTableColumns => false
            case star: AllColumns =>
              val excepted = star.getExceptColumns
              val replaced = star.getReplaceExpressions
              (excepted == null || excepted.isEmpty) && (replaced == null || replaced.isEmpty)
            case _ => false
      case _ => false
