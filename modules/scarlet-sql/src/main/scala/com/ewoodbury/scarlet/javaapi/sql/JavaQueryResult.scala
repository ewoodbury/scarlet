package com.ewoodbury.scarlet.javaapi.sql

import com.ewoodbury.scarlet.api.ScarletEngine
import com.ewoodbury.scarlet.javaapi.{JavaCursor, JavaRow}
import com.ewoodbury.scarlet.sql.SqlResult

/**
 * One SQL result for Java hosts: rows for a row projection, one `Long` for a scalar aggregate.
 * [[rows]] and [[openCursor]] execute the row result — under the
 * [[com.ewoodbury.scarlet.javaapi.JavaEngine]] that created it when an engine overload of
 * [[JavaSql]] was used, and with the options the run retained — and [[scalarValue]] reads the
 * scalar a computed aggregate produced.
 */
final class JavaQueryResult private[javaapi] (
    result: SqlResult,
    engine: Option[ScarletEngine],
):

  /** True when the statement computed a scalar aggregate; false when it projected rows. */
  def isScalar(): Boolean =
    result match
      case SqlResult.Value(_, _) => true
      case SqlResult.Rows(_) => false

  /**
   * The scalar this result computed. Throws `IllegalStateException` when the result projects rows.
   */
  def scalarValue(): Long =
    result match
      case SqlResult.Value(value, _) => value
      case SqlResult.Rows(_) =>
        throw new IllegalStateException("this result projects rows; scalarValue needs a scalar")

  /**
   * Executes the row result and returns its rows in the engine's deterministic row order. Throws
   * `IllegalStateException` when the result is a scalar or when its bound engine has closed.
   */
  def rows(): Array[JavaRow] =
    result match
      case SqlResult.Rows(rows) =>
        val collected = engine.fold(rows.collect())(bound => bound.collect(rows))
        collected.toArray.map(row => new JavaRow(row))
      case SqlResult.Value(_, _) =>
        throw new IllegalStateException("this result is a scalar; rows() needs a row result")

  /**
   * Executes the row result and opens a closeable [[com.ewoodbury.scarlet.javaapi.JavaCursor]]
   * over its columnar batches. Throws `IllegalStateException` when the result is a scalar or when
   * its bound engine has closed.
   */
  def openCursor(): JavaCursor =
    result match
      case SqlResult.Rows(rows) =>
        val cursor = engine.fold(rows.openColumns())(bound => bound.openColumns(rows))
        new JavaCursor(cursor)
      case SqlResult.Value(_, _) =>
        throw new IllegalStateException(
          "this result is a scalar; openCursor() needs a row result",
        )
