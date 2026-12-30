package com.ewoodbury.scarlet.sql

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.Row
import com.ewoodbury.scarlet.core.internal.ScarletFailure
import com.ewoodbury.scarlet.javaapi.sql.SqlFunction
import com.ewoodbury.scarlet.sql.internal.FunctionColumns

/**
 * Vectorized Java and Scala function columns for a Scala `Dataset[Row]` (a `Table`).
 *
 * The function runs in the engine's own column loop with a per-function copy, exactly as a user
 * function does in SQL. Input columns are matched by exact name; the supported types, null rules,
 * argument conversions, exception wrapping, and memory accounting are the same as SQL user
 * functions. The function is called from the action's worker threads and must be safe for
 * concurrent calls. Nothing runs until an action is invoked.
 */
extension (table: Dataset[Row])

  /**
   * Appends one column named `name` computed by `function` over the named input columns. The input
   * columns stay in their original order. The function's result type becomes the new column kind;
   * a `BigDecimal` function must declare `decimalResult(precision, scale)`. A null result is a
   * null cell. An existing column name, a missing input column, or an unsupported argument
   * conversion is refused before any action runs.
   */
  def withFunctionColumn(
      name: String,
      function: SqlFunction,
      columns: String*,
  ): Dataset[Row] =
    val checkedColumns = Option(columns).map(_.toVector).getOrElse {
      throw ScarletFailure.user("column names must not be null")
    }
    FunctionColumns.append(table, name, function, checkedColumns)

  /**
   * Keeps rows where `function` returns true over the named input columns. A null result or false
   * drops the row, matching SQL `WHERE`. The function must return `boolean`; the result keeps the
   * input schema. The function is not called for rows a prior filter has already removed.
   */
  def filterFunction(function: SqlFunction, columns: String*): Dataset[Row] =
    val checkedColumns = Option(columns).map(_.toVector).getOrElse {
      throw ScarletFailure.user("column names must not be null")
    }
    FunctionColumns.filter(table, function, checkedColumns)
