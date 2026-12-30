package com.ewoodbury.scarlet.javaapi.sql

import scala.annotation.varargs

import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.ColumnField
import com.ewoodbury.scarlet.core.internal.{ScarletFailure, WideFields}
import com.ewoodbury.scarlet.javaapi.Table
import com.ewoodbury.scarlet.javaapi.internal.TableHandles
import com.ewoodbury.scarlet.sql.internal.FunctionColumns

/**
 * Vectorized user-function columns for a Java [[Table]].
 *
 * This is the table/DataFrame entry for the same Java and Scala functions used by SQL. The
 * function runs inside the engine's column loop with a per-function copy; see [[SqlFunction]] for
 * supported types, null rules, and concurrency requirements. The returned table is lazy and keeps
 * the input columns.
 */
object TableFunctions:

  /**
   * Returns a table with the original columns followed by column `name`, computed by `function`
   * over the named `columns`. All names are matched exactly.
   */
  @varargs
  def withColumn(
      table: Table,
      name: String,
      function: SqlFunction,
      columns: String*,
  ): Table =
    val checkedTable = Option(table).getOrElse {
      throw ScarletFailure.user("table must not be null")
    }
    val checkedColumns = Option(columns).map(_.toVector).getOrElse {
      throw ScarletFailure.user("column names must not be null")
    }
    val rows =
      FunctionColumns.append(TableHandles.collection(checkedTable), name, function, checkedColumns)
    tableOf(rows)

  /**
   * Returns a table with rows where `function` over `columns` returns true. A false or null result
   * drops the row. The function must return `boolean`. The input schema is unchanged.
   */
  @varargs
  def filter(
      table: Table,
      function: SqlFunction,
      columns: String*,
  ): Table =
    val checkedTable = Option(table).getOrElse {
      throw ScarletFailure.user("table must not be null")
    }
    val checkedColumns = Option(columns).map(_.toVector).getOrElse {
      throw ScarletFailure.user("column names must not be null")
    }
    val rows =
      FunctionColumns.filter(TableHandles.collection(checkedTable), function, checkedColumns)
    tableOf(rows)

  private def tableOf(
      rows: com.ewoodbury.scarlet.api.Dataset[com.ewoodbury.scarlet.core.Row],
  ): Table =
    val fields: Vector[ColumnField] = WideFields
      .known(DatasetPlans.plan(rows))
      .getOrElse(Vector.empty[ColumnField])
    new Table(rows, fields)
